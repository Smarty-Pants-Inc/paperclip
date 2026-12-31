// Fork integration test (real embedded Postgres, the product's own task context, session preparation and runtime
// selection; the provider is never started). A kept Pi session whose task brief changed only its server-generated
// "other runs you hold" advisory block still opens with the compact continuation. A real edit to the task description
// still opens with the full first-turn framing.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentTaskSessions,
  companies,
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { secretService } from "../services/secrets.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { selectHeartbeatRuntime, type HeartbeatRuntimeSelectionInput } from "../services/heartbeat/runtime-selection.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { prepareHeartbeatTaskContext } from "../services/heartbeat/task-context.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";
import { resolveHeartbeatNativeRuntimeMode } from "../services/native-runtime/runtime-mode.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping kept Pi session other-run continuation test: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

describePostgres("a kept Pi session when only the other-runs advisory block changes", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("kept-pi-other-runs-continuation-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-kept-pi-other-runs-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await removeNativeHarnessBackup(home);
    if (home) await rm(home, { recursive: true, force: true });
  });

  const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Kept Pi continuation fixture", issuePrefix: `K${companyId.slice(0, 6)}` });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Pi agent", adapterType: "paperclip_runner", status: "running",
      adapterConfig: { ...piConfig },
    });
    await db.insert(issues).values({
      id: issueId, companyId, title: "Publish the bridge report", description: "Report on the bridge's load.",
      status: "in_progress", priority: "medium", assigneeAgentId: agentId, issueNumber: 1,
    });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const bundle = await agentInstructionsService(db).materializeManagedBundle(agent!, {
      "AGENTS.md": "# Instructions\nKeep the bridge report accurate.\n",
    }, { entryFile: "AGENTS.md", replaceExisting: true });
    await db.update(agents).set({ adapterConfig: { ...bundle.adapterConfig, ...piConfig } }).where(eq(agents.id, agentId));
    return { companyId, agentId, issueId };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  /** One heartbeat's real task context, session preparation and configuration; the provider is never started. */
  async function prepareTurn(f: Fixture) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const context: Record<string, unknown> = {
      issueId: f.issueId, taskKey: f.issueId, wakeReason: "issue_monitor_due", source: "issue.monitor",
    };
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, scopeKind: "issue",
      status: "running", contextSnapshot: context,
    }).returning();
    const runState = createHeartbeatRunState(db);
    const environment = await environmentService(db).ensureLocalEnvironment();
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!, agent: agent!,
      task: {
        issueId: f.issueId, context, responsibleUserId: null, adoptingLiveRunner: false,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null },
      },
      config: { sourceWorkspaceConfig: agent!.adapterConfig, aiBinding: undefined },
      policy: {
        trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} },
        useIsolatedTaskDirectory: false, explicitTaskDirectory: false, requestedExecutionWorkspaceMode: "shared_workspace",
      },
      environment: {
        selectedEnvironmentId: environment.id, selectedEnvironmentForConfig: environment,
        environmentSelectionSnapshot: null, resolvedInstanceSettings, persistedNativeExecutionInput: null,
      },
      services: {
        secretsSvc: secretService(db), companySkills: companySkillService(db),
        appendRunEvent: async (runRow: { companyId: string; id: string; agentId: string }, event: object) => {
          await appendHeartbeatRunEvent(db,
            { companyId: runRow.companyId, runId: runRow.id, agentId: runRow.agentId, ...event } as never);
        },
        finalizeAiConnectionBusyDeferral: async () => { throw new Error("no shared AI connection is bound in this fixture"); },
      },
      onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: () => {}, onIdentityRedactorPrepared: () => {},
    } as Parameters<typeof prepareHeartbeatExecutionConfiguration>[1]);
    if (!configured.prepared) throw new Error("configuration did not finish");
    const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const preparation = createHeartbeatRunPreparation(db);
    const issueContext = await preparation.getIssueExecutionContext(f.companyId, f.issueId);
    const preparedTask = await prepareHeartbeatTaskContext(db, {
      run: run!, agent: agent!,
      task: { issueRef: issue!, issueContext, context, taskSession: taskSession ?? null },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: resolvedInstanceSettings.experimental ?? {} },
      services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
    });
    await db.update(heartbeatRuns).set({ contextSnapshot: context }).where(eq(heartbeatRuns.id, run!.id));
    const session = await prepareHeartbeatSession(db, {
      run: run!, agent: agent!,
      task: {
        context, issueRef: { id: f.issueId }, issueContext: issueContext ?? { updatedAt: new Date("2026-12-13T00:00:00Z") },
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
      },
      session: {
        taskSession: taskSession ?? null, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null,
        sessionCodec: getAdapterSessionCodec("paperclip_runner"),
      },
      config: {
        runtimeConfig: configured.runtimeConfig, agentIdentity: configured.agentIdentity,
        issueAssigneeOverrides: null, originalAiIssueOverrides: null, managedAiRuntime: undefined,
        aiBinding: undefined, requestedAiBinding: undefined, secretManifest: configured.secretManifest,
        runtimeSkillEntries: configured.runtimeSkillEntries, routineEnvContext: { env: null },
      },
      workspace: {
        requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null,
      },
      environment: {
        environmentResolution: { source: "instance_default" }, selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment,
      },
      getLatestAgentConfigRevision: runState.getLatestAgentConfigRevision,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
    return { run: run!, agent: agent!, issue: issue!, issueContext, context, configured, session, preparedTask, runState };
  }

  /** The native execution the product's own runtime selection chooses for this turn. */
  async function selectTurn(f: Fixture, prepared: Awaited<ReturnType<typeof prepareTurn>>) {
    const now = new Date();
    const input: HeartbeatRuntimeSelectionInput = {
      run: prepared.run,
      agent: prepared.agent,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({
        persisted: prepared.run, enabled: true, runtimeConfig: prepared.agent.runtimeConfig,
        adapterConfig: prepared.agent.adapterConfig, agent: prepared.agent, issue: prepared.issue,
        target: null, workspaceId: null,
      }),
      task: {
        issueRef: prepared.issue, issueContext: prepared.issueContext, context: prepared.context,
        executionContinuation: prepared.preparedTask.executionContinuation,
        safeWakeComments: prepared.preparedTask.safeWakeComments, safeWakeCommentContext: null,
        paperclipWakePayload: prepared.preparedTask.paperclipWakePayload, acceptedPlanContinuationWake: false,
      },
      session: {
        persistedNativeExecutionInput: null, persistedRunnerProfile: {},
        taskResumeSessionId: prepared.session.taskResumeSessionId, isFailedChatRunRetry: false,
        getFreshSessionHandoff: prepared.session.getFreshSessionHandoff,
      },
      workspace: {
        persistedExecutionWorkspace: null,
        executionWorkspace: { cwd: home, repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [],
        activeEnvironmentLease: {
          lease: {
            id: randomUUID(), companyId: f.companyId, environmentId: null, executionWorkspaceId: null,
            issueId: f.issueId, heartbeatRunId: prepared.run.id, status: "active", leasePolicy: "ephemeral",
            provider: null, providerLeaseId: null, acquiredAt: now, lastUsedAt: now, expiresAt: null,
            releasedAt: null, failureReason: null, cleanupStatus: null, metadata: null, createdAt: now, updatedAt: now,
          },
        },
      },
      config: {
        runtimeConfig: prepared.configured.runtimeConfig, runtimeSkillEntries: prepared.configured.runtimeSkillEntries,
        runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: prepared.configured.agentIdentity,
        issueAssigneeOverrides: null, resolvedConfig: prepared.configured.resolvedConfig, managedAiRuntime: undefined,
      },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null },
      issuesSvc: issueService(db), runtimeEnv: {},
      onAdapterEvent: async () => {}, onNativeLifecycleSelected() {}, onProviderResourceDisposition() {},
      onNativeOwnershipHeld() {}, stopControllerLease() {},
    };
    const selected = await selectHeartbeatRuntime(db, input);
    if (!selected.selected || !selected.nativeExecution || !("runtimeContext" in selected.nativeExecution)
      || selected.nativeExecution.schema === "paperclip.native-execution-input.v3") {
      throw new Error("The Pi runtime was not selected");
    }
    return selected.nativeExecution;
  }

  /** Settle an accepted turn: saved checkpoint, accepted event and the task session pointer the next run reads. */
  async function acceptTurn(f: Fixture, prepared: Awaited<ReturnType<typeof prepareTurn>>,
    execution: Awaited<ReturnType<typeof selectTurn>>) {
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, prepared.run.id));
    const providerSessionId = randomUUID();
    const profile = saved!.runnerProfileJson as Record<string, unknown>;
    await db.update(heartbeatRuns).set({
      status: "succeeded", finishedAt: new Date(),
      runnerProfileJson: {
        ...profile,
        sessionCheckpoint: {
          backendKind: "runner", driverKind: "pi_rpc",
          sessionId: providerSessionId, providerSessionId,
          identity: {
            runId: prepared.run.id, sessionId: execution.session.normalizedSessionId,
            companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
          },
        },
      },
    }).where(eq(heartbeatRuns.id, prepared.run.id));
    await db.insert(heartbeatRunEvents).values([
      { companyId: f.companyId, agentId: f.agentId, runId: prepared.run.id, seq: 1, eventType: "turn.started" },
      { companyId: f.companyId, agentId: f.agentId, runId: prepared.run.id, seq: 2, eventType: "turn.accepted" },
    ]);
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams(
      { sessionId: execution.session.normalizedSessionId },
      prepared.session.configuredModel, prepared.session.sessionConfigMetadata,
    );
    await prepared.runState.upsertTaskSession({
      companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
      sessionParamsJson, sessionDisplayId: execution.session.normalizedSessionId,
      lastRunId: prepared.run.id, lastError: null,
    });
  }

  async function addAnotherLiveRun(f: Fixture) {
    const otherIssueId = randomUUID();
    await db.insert(issues).values({
      id: otherIssueId, companyId: f.companyId, title: "Other bridge task", description: "Another task is open.",
      status: "in_progress", priority: "medium", assigneeAgentId: f.agentId, issueNumber: 2,
    });
    const otherRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: otherRunId, companyId: f.companyId, agentId: f.agentId, issueId: otherIssueId,
      nativeIssueId: otherIssueId, status: "running", runtimeMode: "native", invocationSource: "automation",
    });
    await db.update(issues).set({ executionRunId: otherRunId }).where(eq(issues.id, otherIssueId));
    return { otherIssueId, otherRunId };
  }

  it("keeps the continuation prompt when only the other-live-runs block changes, and still opens full on a description edit", async () => {
    const f = await seed();

    const firstTurn = await prepareTurn(f);
    const firstExecution = await selectTurn(f, firstTurn);
    expect(firstExecution.provider.kind, "a Pi native execution").toBe("pi_rpc");
    const keptSessionId = firstExecution.session.normalizedSessionId;
    await acceptTurn(f, firstTurn, firstExecution);

    // Between turns only the set of the agent's other live runs changes: the server-generated advisory block differs.
    const other = await addAnotherLiveRun(f);
    const secondTurn = await prepareTurn(f);
    expect(String(secondTurn.context.paperclipTaskMarkdown), "the task brief names the other live run")
      .toContain(other.otherIssueId);
    const secondExecution = await selectTurn(f, secondTurn);
    expect(secondExecution.provider.kind, "the kept Pi session").toBe("pi_rpc");
    expect(secondExecution.session.normalizedSessionId, "the same kept Pi session").toBe(keptSessionId);
    expect(secondExecution.continuationPrompt, "a compact continuation prompt").toEqual(expect.any(String));
    const continuation = JSON.parse(secondExecution.continuationPrompt!) as { tasksHeldByOtherRuns?: { state?: string; advisory?: string } };
    expect(continuation.tasksHeldByOtherRuns?.state).toBe("active");
    expect(continuation.tasksHeldByOtherRuns?.advisory).toContain(other.otherIssueId);
    expect(secondExecution.continuationPrompt).not.toBe(secondExecution.task.prompt);
    expect(Buffer.byteLength(secondExecution.continuationPrompt!, "utf8"))
      .toBeLessThan(Buffer.byteLength(secondExecution.task.prompt, "utf8"));
    await acceptTurn(f, secondTurn, secondExecution);

    // Control: a real assignment change (the task description edited) still opens with the full first-turn framing.
    await db.update(issues).set({ description: "Publish the corrected bridge report on Friday." }).where(eq(issues.id, f.issueId));
    const controlTurn = await prepareTurn(f);
    const controlExecution = await selectTurn(f, controlTurn);
    expect(controlExecution.continuationPrompt ?? null, "the full opening").toBeNull();
    expect(controlExecution.task.prompt).toContain("Publish the corrected bridge report on Friday.");
  }, 120_000);
});
