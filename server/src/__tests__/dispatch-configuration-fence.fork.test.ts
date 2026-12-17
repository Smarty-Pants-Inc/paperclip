import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, companySecretBindings, companySecretVersions, createDb, environments, heartbeatRunEvents,
  heartbeatRuns, issueComments, issues, projects } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";
import { registerServerAdapter, unregisterServerAdapter, type AdapterExecutionContext } from "../adapters/index.js";
import { heartbeatService } from "../services/heartbeat.js";
import { defaultWarmTurnPrepareCache } from "../services/heartbeat/warm-turn-prepare-cache.js";
import { secretService } from "../services/secrets.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { readHeldNativeTurnWork } from "../services/native-runtime/held-native-turn.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

// One-shot steps that land a secret change after the turn read its configuration and
// before the final ownership lock: right after the warm re-check, or after the budget
// reservation that every dispatch (cold or warm) takes just before the final gate.
const steps = vi.hoisted(() => ({ afterWarmCheck: null as null | (() => Promise<void>), afterReservation: null as null | (() => Promise<void>),
  cloud: false }));
// The Cloud term of the managed-sandbox floor. A whole Cloud tenant also needs Cloud storage
// and runtime configuration that this fixture does not stand up; only the floor is switched.
vi.mock("../services/managed-sandbox-host-floor.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/managed-sandbox-host-floor.js")>();
  return { ...actual, managedSandboxRequired: (experimental: Parameters<typeof actual.managedSandboxRequired>[0]) =>
    steps.cloud || actual.managedSandboxRequired(experimental) };
});
vi.mock("../services/heartbeat/execution-configuration-fence.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/heartbeat/execution-configuration-fence.js")>();
  return { ...actual, runtimeSecretManifestIsCurrent: async (...args: Parameters<typeof actual.runtimeSecretManifestIsCurrent>) => {
    const current = await actual.runtimeSecretManifestIsCurrent(...args);
    const step = steps.afterWarmCheck;
    steps.afterWarmCheck = null;
    await step?.();
    return current;
  } };
});
vi.mock("../services/budget-reservations.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/budget-reservations.js")>();
  return { ...actual, reserveRunBudget: async (...args: Parameters<typeof actual.reserveRunBudget>) => {
    const reservation = await actual.reserveRunBudget(...args);
    const step = steps.afterReservation;
    steps.afterReservation = null;
    await step?.();
    return reservation;
  } };
});

const support = recoveryPostgresSupport;
const describePostgres = support.supported ? describe : describe.skip;
if (!support.supported) console.warn(`Skipping dispatch configuration fence tests: ${support.reason}`);

// The production dispatch gate (heartbeat -> run dispatch -> final ownership lock -> handoff)
// re-checks the consumed secret manifest under lock. What matters is what the launched turn's
// environment carries: a rotated value supersedes (the same wake is prepared again with the
// current value); a revoked value blocks before any adapter work.
describePostgres("dispatch runs the locked configuration check before handoff (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const launches = new Map<string, AdapterExecutionContext[]>();
  const adapterType = "codex_local";
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: string;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("dispatch-configuration-fence-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-dispatch-fence-"));
    process.env.PAPERCLIP_HOME = home;
    heartbeat = heartbeatService(db);
    registerServerAdapter({
      type: adapterType, supportsLocalAgentJwt: false,
      execute: async input => {
        launches.set(input.agent.id, [...launches.get(input.agent.id) ?? [], input]);
        // Leave the task in a settled state so no disposition repair wake follows.
        await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, String(input.context.issueId)));
        const env = input.config.env as Record<string, string>;
        // The turn prints its credential; the run log and invoke trace must mask it.
        await input.onMeta?.({ adapterType, command: "fixture", env, prompt: "fixture" });
        await input.onLog("stdout", `using token=${env.DEPLOY_TOKEN}\n`);
        return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
      },
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }),
    });
  }, 60_000);
  afterEach(() => { steps.afterWarmCheck = null; steps.afterReservation = null; vi.restoreAllMocks(); });
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    unregisterServerAdapter(adapterType);
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  async function seed(secretValue: string) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), projectId = randomUUID();
    const userId = `dispatch-fence-user-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Dispatch fence user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Dispatch fence company", issuePrefix: `F${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(projects).values({ id: projectId, companyId, name: "Dispatch fence project" });
    const secret = await secretService(db).create(companyId, { name: "DEPLOY_TOKEN", provider: "local_encrypted", value: secretValue });
    await db.insert(agents).values({ id: agentId, companyId, name: "Dispatch fence agent", adapterType, status: "idle",
      adapterConfig: { model: "agent-model", env: { DEPLOY_TOKEN: { type: "secret_ref", secretId: secret.id } } }, runtimeConfig: {} });
    await db.insert(companySecretBindings).values({ companyId, secretId: secret.id, targetType: "agent", targetId: agentId, configPath: "env.DEPLOY_TOKEN" });
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Dispatch fence fixture", status: "todo", assigneeAgentId: agentId,
      responsibleUserId: userId, issueNumber: 1 });
    return { companyId, agentId, issueId, userId, secretId: secret.id };
  }

  async function wake(f: Awaited<ReturnType<typeof seed>>, instruction: string, driver = heartbeat) {
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: instruction }).returning();
    const run = await driver.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId, commentId: comment!.id }, contextSnapshot: { issueId: f.issueId, wakeCommentId: comment!.id } });
    expect(run).not.toBeNull();
    // A superseded turn is parked and prepared again by the ordinary queue; wait for it to settle.
    const deadline = Date.now() + 30_000;
    let finished: typeof heartbeatRuns.$inferSelect | undefined;
    for (;;) {
      await driver.drainActiveRunExecutions();
      [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      if (!finished || ["succeeded", "failed", "cancelled", "timed_out"].includes(finished.status) || Date.now() > deadline) break;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    return { run: finished!, commentId: comment!.id, launches: (launches.get(f.agentId) ?? []).filter(input => input.runId === run!.id) };
  }

  const launchedToken = (input: AdapterExecutionContext | undefined) => (input?.config.env as Record<string, string> | undefined)?.DEPLOY_TOKEN;

  async function persistedText(runId: string) {
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    const log = await heartbeat.readLog(runId).then(result => JSON.stringify(result), () => "");
    return JSON.stringify(events) + log;
  }

  async function warmFollowUp(oldValue: string) {
    const f = await seed(oldValue);
    const first = await wake(f, "first instruction");
    expect(first.run.status, first.run.error ?? undefined).toBe("succeeded");
    expect(launchedToken(first.launches.at(-1))).toBe(oldValue);
    expect(defaultWarmTurnPrepareCache.has({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId })).toBe(true);
    return f;
  }

  it("warm follow-up: a rotation after the warm read supersedes; the turn launches with the new value, masked", async () => {
    const oldValue = "deploy-token-warm-before-rotation-0123456789";
    const newValue = "deploy-token-warm-after-rotation-9876543210";
    const f = await warmFollowUp(oldValue);
    let changed = false;
    steps.afterWarmCheck = async () => {
      await secretService(db).rotate(f.secretId, { value: newValue, preserveAiSessionEpoch: true });
      changed = true;
    };
    const followUp = await wake(f, "follow-up instruction");
    expect(changed).toBe(true); // the follow-up took the warm path
    expect(followUp.launches.map(launchedToken)).toEqual([newValue]);
    expect(followUp.run.status, followUp.run.error ?? undefined).toBe("succeeded");
    // The same wake, with its instruction, was prepared again rather than lost.
    expect(followUp.launches[0]?.context.wakeCommentId).toBe(followUp.commentId);
    const text = await persistedText(followUp.run.id);
    expect(text).toContain("configuration_superseded"); // refused at the gate, then prepared again
    expect(text).toContain("using token=");
    expect(text).not.toContain(newValue);
    expect(text).not.toContain(oldValue);
  });

  it("warm follow-up: a revocation after the warm read blocks the turn with the named error", async () => {
    const value = "deploy-token-warm-revoked-0123456789";
    const f = await warmFollowUp(value);
    steps.afterWarmCheck = async () => {
      await db.update(companySecretVersions).set({ revokedAt: new Date() }).where(eq(companySecretVersions.secretId, f.secretId));
    };
    const followUp = await wake(f, "follow-up after revocation");
    expect(steps.afterWarmCheck).toBeNull(); // the follow-up took the warm path
    expect(followUp.launches.map(launchedToken)).toEqual([]);
    expect(followUp.run.status).toBe("failed");
    expect(followUp.run.error).toContain("The required secret version is missing or revoked.");
    expect(await persistedText(followUp.run.id)).not.toContain(value);
    expect(defaultWarmTurnPrepareCache.has({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId })).toBe(false);
    // The person's instruction remains on the task for a retry after repair.
    expect((await db.select().from(issueComments).where(eq(issueComments.id, followUp.commentId)))).toHaveLength(1);
  });

  it.each(["rotation", "revocation"] as const)("cold run: a %s after preparation reaches the final gate", async change => {
    const oldValue = `deploy-token-cold-${change}-before-0123456789`;
    const newValue = `deploy-token-cold-${change}-after-9876543210`;
    const f = await seed(oldValue);
    steps.afterReservation = async () => {
      if (change === "rotation") await secretService(db).rotate(f.secretId, { value: newValue, preserveAiSessionEpoch: true });
      else await db.update(companySecretVersions).set({ revokedAt: new Date() }).where(eq(companySecretVersions.secretId, f.secretId));
    };
    const cold = await wake(f, "first instruction");
    expect(steps.afterReservation).toBeNull();
    if (change === "rotation") {
      expect(cold.launches.map(launchedToken)).toEqual([newValue]);
      expect(cold.run.status, cold.run.error ?? undefined).toBe("succeeded");
      const text = await persistedText(cold.run.id);
      expect(text).toContain("configuration_superseded");
      expect(text).not.toContain(newValue);
    } else {
      expect(cold.launches.map(launchedToken)).toEqual([]);
      expect(cold.run.status).toBe("failed");
      expect(cold.run.error).toContain("The required secret version is missing or revoked.");
    }
  });

  // A Cloud instance always requires the managed sandbox, whatever the experimental flag says.
  // Preparation records that floor; the final gate must compare the same floor, not the flag alone.
  it("Cloud with the managed-sandbox flag off: unchanged settings launch on the managed sandbox, cold and follow-up", async () => {
    const managedId = randomUUID();
    await db.insert(environments).values({ id: managedId, name: "Platform sandbox", driver: "sandbox", status: "active",
      config: { provider: "fake", image: "fake:test" }, metadata: { managedByPaperclip: true } });
    await instanceSettingsService(db).updateExperimental({ enableManagedSandboxOnly: false });
    steps.cloud = true;
    // The fake sandbox provider runs no commands itself; run its setup commands on the host.
    const sandboxed = heartbeatService(db, { environmentRuntime: { ...environmentRuntimeService(db), execute: async input => ({
      exitCode: 0, stdout: execFileSync(input.command, input.args ?? [], { cwd: home, input: input.stdin, encoding: "utf8", env: { ...process.env, ...input.env } }),
      stderr: "", signal: null, timedOut: false,
    }) } });
    try {
      const value = "deploy-token-cloud-flag-off-0123456789";
      const f = await seed(value);
      const turns: (typeof heartbeatRuns.$inferSelect)[] = [];
      for (const instruction of ["first instruction", "follow-up instruction"]) {
        const turn = await wake(f, instruction, sandboxed);
        const text = await persistedText(turn.run.id);
        expect(text).not.toContain("configuration_churn");
        expect(text).not.toContain("configuration_superseded");
        expect(turn.run.status, turn.run.error ?? undefined).toBe("succeeded");
        expect(turn.launches.map(launchedToken)).toEqual([value]);
        expect(turn.launches[0]?.context.paperclipEnvironment).toMatchObject({ id: managedId, driver: "sandbox" });
        turns.push(turn.run);
      }
      // A held native turn admitted with this recorded selection, and an older admission that
      // recorded only its environment, are unchanged by unchanged settings: no configuration end.
      const recorded = turns[0]!.contextSnapshot as Record<string, unknown>;
      expect(recorded.paperclipHeldConfiguration).toMatchObject({ selection: { managedSandboxOnly: true } });
      for (const contextSnapshot of [
        { paperclipHeldConfiguration: recorded.paperclipHeldConfiguration, paperclipEnvironment: recorded.paperclipEnvironment },
        { paperclipEnvironment: recorded.paperclipEnvironment },
      ]) {
        const runId = randomUUID();
        await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "running",
          runtimeMode: "native", nativeIssueId: f.issueId, contextSnapshot });
        const held = await readHeldNativeTurnWork(db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId });
        expect(held?.endRequested, JSON.stringify(Object.keys(contextSnapshot))).toBe(false);
        await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      }
    } finally {
      await sandboxed.drainActiveRunExecutions();
      steps.cloud = false;
      await db.update(environments).set({ status: "archived" }).where(eq(environments.id, managedId));
    }
  }, 120_000);
});
