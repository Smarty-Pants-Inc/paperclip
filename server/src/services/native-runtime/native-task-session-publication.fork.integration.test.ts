import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { agents, agentTaskSessions, companies, companyMemberships, completionContracts, createDb, heartbeatRuns, issues,
  nativeRunFinalizations, type Db } from "@paperclipai/db";
import { aiConnectionService } from "../ai-connections.js";
import { prepareManagedAiRuntime } from "../ai-connection-runtime.js";
import { stampReadTrackedRun } from "../managed-ai-session-personal-use.js";
import { prepareHeartbeatSession } from "../heartbeat/session-preparation.js";
import { getAdapterSessionCodec } from "../heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../heartbeat/workspaces.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import type { PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { applyRunnerGoalPrpEvent } from "../runner-goals.js";
import { PaperclipControlPlanePort, type PaperclipControlPlaneBinding } from "./paperclip-control-plane-port.js";
import type { NativeTaskSessionPublicationContext } from "./native-task-session-publication.js";

// A task session whose saved fingerprint no longer matches the current configuration cannot be resumed by any run. When the
// task is blocked, a comment's run is not the execution owner, so the upstream fence (runner-goals.ts currentFreshSession)
// kept its fresh session from replacing the row: the row stayed stale, and every later comment reset again. The fork lets
// that run publish its fresh session only when nobody else can own the row: no run holds execution, the run is the
// assignee's, the earlier owner is terminal with no unfinished goal, and the saved fingerprint differs from this run's.
const external = resolveExternalTestDatabaseUrl("PAPERCLIP_NATIVE_PUBLICATION_TEST_DATABASE_URL");
describe("a stale task session on a blocked task (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | null = null;
  let db: Db;
  beforeAll(async () => {
    if (!external) temporary = await startRecoveryPostgres("native-publication-fork-");
    db = createDb(external ?? temporary!.connectionString, { maxConnections: 2 });
  });
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  /** A blocked task, its assignee, and a task session saved by an earlier, finished run under fingerprint `stored`. */
  async function blockedTask(stored = "fingerprint-before") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), contractId = randomUUID();
    const priorRunId = randomUUID(), priorSessionId = randomUUID(), priorRunner = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Stale pointer", issuePrefix: `S${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Stale pointer", adapterType: "paperclip_runner", status: "running" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Stale pointer", status: "blocked", assigneeAgentId: agentId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Conformance", criteria: [{ id: "objective", requirement: "Complete" }] },
      canonicalSha256: "stale-contract", createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: priorRunId, companyId, agentId, nativeIssueId: issueId, nativeSessionId: priorSessionId,
      runnerInstanceId: priorRunner, runtimeMode: "native", status: "succeeded",
      createdAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 30_000) });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId: priorSessionId, __paperclipConfigFingerprint: stored, __paperclipConfigFingerprintVersion: 1 },
      sessionDisplayId: "prior-provider-thread", lastRunId: priorRunId,
      goalSourceId: `${priorRunner}:${priorRunId}`, goalSourceCursor: 139 });
    return { companyId, agentId, issueId, contractId, priorRunId, priorSessionId };
  }

  /** One comment's run on the task: its goal event, its accepted result, then its terminal checkpoint. */
  async function commentRun(task: Awaited<ReturnType<typeof blockedTask>>, input: { sessionId?: string; fingerprint: string;
    identity?: { lastRunId: string | null; identityCompatible: boolean } }) {
    const { companyId, agentId, issueId, contractId } = task;
    const runId = randomUUID(), sessionId = input.sessionId ?? randomUUID(), runner = randomUUID(), control = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runner, completionContractId: contractId,
      completionContractSha256: "stale-contract", startedAt: new Date(), runnerProfileJson: {} });
    const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: "stale-boot", generation: 1, leaseOwner: "stale-owner" };
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed",
      controllerBootId: owner.bootId, controllerGeneration: owner.generation, leaseOwner: owner.leaseOwner,
      leaseExpiresAt: new Date(Date.now() + 60_000) });
    const binding: PaperclipControlPlaneBinding = { companyId, agentId, issueId, runId, sessionId,
      completionContractId: contractId, completionContractSha256: "stale-contract", sourceInstanceId: runner,
      controlPlaneSourceInstanceId: control };
    // What this run's session preparation decided about the row it read (session-preparation.ts taskSessionCredentialCompatible).
    const [row] = await db.select({ lastRunId: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
    const context: NativeTaskSessionPublicationContext = { taskKey: issueId, adapterType: "paperclip_runner",
      sessionParamsJson: { cwd: "/working", __paperclipConfigFingerprint: input.fingerprint, __paperclipConfigFingerprintVersion: 1 },
      staleTakeover: input.identity ?? { lastRunId: row?.lastRunId ?? null, identityCompatible: true } } as NativeTaskSessionPublicationContext;
    const snapshot: PersistedNativeSession = { backendKind: "mock", sessionId, identity: { companyId, agentId, issueId, runId, sessionId },
      providerSessionId: `provider-${runId}`, activeTurnId: null, pendingRuntimeRequests: [], goal: null,
      semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL };
    const port = new PaperclipControlPlanePort(db, binding, { taskSessionPublication: context, taskSessionPublicationOwner: owner });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: snapshot.identity, sourceInstanceId: runner });
    await applyRunnerGoalPrpEvent(db, { ...binding, adapterType: context.adapterType }, {
      eventType: "session.goal.snapshot", sourceInstanceId: runner, sourceRunId: runId, sourceSeq: 1, payload: { goal: null, workingNow: false },
    });
    await new PaperclipControlPlanePort(db, binding).completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT,
      terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: `turn-${runId}` });
    await port.checkpointSession(snapshot);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [session] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
    return { runId, sessionId, runner, outcome: (run.runnerProfileJson?.nativeTaskSessionPublication as { outcome?: string } | undefined)?.outcome, session };
  }

  it("publishes a comment's fresh session over a stale row, and the next comment keeps it", async () => {
    const task = await blockedTask("fingerprint-before");
    const first = await commentRun(task, { fingerprint: "fingerprint-now" });
    expect(first.outcome).toBe("published");
    expect(first.session).toMatchObject({ lastRunId: first.runId, sessionDisplayId: `provider-${first.runId}`,
      sessionParamsJson: { sessionId: first.sessionId, __paperclipConfigFingerprint: "fingerprint-now" },
      goalSourceId: `${first.runner}:${first.runId}` });
    // The next comment resumes that session under the same configuration: the row follows it, as for any kept session.
    const next = await commentRun(task, { sessionId: first.sessionId, fingerprint: "fingerprint-now" });
    expect(next.outcome).toBe("published");
    expect(next.session).toMatchObject({ lastRunId: next.runId, sessionParamsJson: { sessionId: first.sessionId },
      goalSourceId: `${next.runner}:${next.runId}` });
  });

  it.each(["another run holds execution", "same fingerprint", "not the assignee", "earlier goal unfinished", "earlier owner still running"] as const)(
    "keeps the row when someone else could still own it (%s)", async kind => {
      const task = await blockedTask(kind === "same fingerprint" ? "fingerprint-now" : "fingerprint-before");
      if (kind === "another run holds execution") {
        const holder = randomUUID();
        await db.insert(heartbeatRuns).values({ id: holder, companyId: task.companyId, agentId: task.agentId, status: "running",
          runtimeMode: "native", nativeIssueId: task.issueId });
        await db.update(issues).set({ executionRunId: holder }).where(eq(issues.id, task.issueId));
      }
      if (kind === "not the assignee") await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, task.issueId));
      if (kind === "earlier goal unfinished") await db.update(agentTaskSessions).set({ goalJson: { objective: "Unfinished", status: "active" },
        goalStatus: "active" }).where(eq(agentTaskSessions.taskKey, task.issueId));
      if (kind === "earlier owner still running") await db.update(heartbeatRuns).set({ status: "running", finishedAt: null })
        .where(eq(heartbeatRuns.id, task.priorRunId));
      const run = await commentRun(task, { fingerprint: "fingerprint-now" });
      expect(run.outcome).toBe("suppressed_newer");
      expect(run.session).toMatchObject({ lastRunId: task.priorRunId, sessionParamsJson: { sessionId: task.priorSessionId } });
    });

  // The row's saved session belongs to an AI identity. A run whose identity could not have resumed it (another person on an
  // organization grant across a personal-credential boundary: session preparation's taskSessionCredentialCompatible is false)
  // must not take the row over: the writer's next run would lose its own conversation. A row changed since this run read it
  // is not taken over either.
  it.each(["identity incompatible", "row changed since preparation"] as const)("keeps the writer's row (%s)", async kind => {
    const task = await blockedTask("fingerprint-before");
    const identity = kind === "identity incompatible"
      ? { lastRunId: task.priorRunId, identityCompatible: false } : { lastRunId: randomUUID(), identityCompatible: true };
    const run = await commentRun(task, { fingerprint: "fingerprint-now", identity });
    expect(run.outcome).toBe("suppressed_newer");
    expect(run.session).toMatchObject({ lastRunId: task.priorRunId, sessionParamsJson: { sessionId: task.priorSessionId } });
  });

  /**
   * A blocked task on an organization grant, run through the real managed AI runtime and session preparation. `run` is one run
   * for a person: managed (the agent's AI account) or not (the environment uses authentication configured on the remote
   * machine: no AI binding and no managed runtime, as execution-configuration.ts and heartbeat.ts select it). `config` changes
   * the agent's adapter configuration from that run on, so the saved fingerprint no longer matches.
   */
  async function realSelectionTask(cleanup: Array<() => Promise<void>>, input: { personalCredential: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), contractId = randomUUID();
    const agentConfig = { provider: "pi_rpc", model: "paperclip/gateway-model" };
    await db.insert(companies).values({ id: companyId, name: "Stale identity", issuePrefix: `I${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi", adapterType: "paperclip_runner", status: "running", adapterConfig: agentConfig });
    await db.insert(companyMemberships).values(["writer-a", "commenter-b"].map(principalId =>
      ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "member" })));
    await db.insert(issues).values({ id: issueId, companyId, title: "Stale identity", status: "blocked", assigneeAgentId: agentId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Conformance", criteria: [{ id: "objective", requirement: "Complete" }] },
      canonicalSha256: "stale-contract", createdByActorType: "system", createdByActorId: "test" });
    const service = aiConnectionService(db);
    const shared = await service.save(companyId, "writer-a", { provider: "openai", method: "api_key", ownership: "shared",
      name: "Company gateway", apiKey: "fixture-shared", agentIds: [], allAgents: true,
      routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: "https://gateway.example/v1", models: [{ id: "gateway-model" }] } },
      "fixture-shared");
    // With a personal credential, A's conversations are A's alone: no other person may continue one.
    if (input.personalCredential) await service.save(companyId, "writer-a", { provider: "openai", method: "api_key", ownership: "personal",
      name: "A's own key", apiKey: "fixture-a", agentIds: [], allAgents: true }, "fixture-a");
    const binding = { provider: "openai", method: "api_key", mode: "shared", ...shared };
    let configChange: Record<string, unknown> = {};

    /** One run for `person`: the real session preparation, then the run as the Runner reports it, then its publication. */
    const run = async (person: string, options: { managed?: boolean; config?: Record<string, unknown> } = {}) => {
      const managed = options.managed ?? true;
      if (options.config) configChange = options.config;
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      const runtime = managed ? await prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId: person,
        adapterType: "paperclip_runner", binding: binding as never, config: { ...agentConfig, ...configChange } }) : undefined;
      if (runtime) cleanup.push(() => runtime.cleanup());
      const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
      const runId = randomUUID(), runner = randomUUID(), control = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
        runtimeMode: "native", responsibleUserId: person, runnerInstanceId: runner, completionContractId: contractId,
        completionContractSha256: "stale-contract", startedAt: new Date(), runnerProfileJson: {}, contextSnapshot: {} });
      // As the queue's claim stamps every run this release starts: its reads are counted from the start (queue.ts).
      await stampReadTrackedRun(db, { companyId, runId });
      const codec = getAdapterSessionCodec("paperclip_runner");
      const prepared = await prepareHeartbeatSession(db, {
        run: { id: runId, createdAt: new Date() }, agent: agent!,
        task: { context: { issueId, taskKey: issueId }, issueRef: { id: issueId }, issueContext: null, taskProjectContext: null,
          workspaceProjectContext: null, wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
        session: { taskSession: taskSession ?? null, taskSessionDecodedParams: (taskSession?.sessionParamsJson ?? null) as Record<string, unknown> | null,
          explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: codec },
        config: { runtimeConfig: { ...agentConfig, ...configChange, ...runtime?.config }, agentIdentity: undefined, issueAssigneeOverrides: null,
          originalAiIssueOverrides: null, managedAiRuntime: runtime, responsibleUserId: person, aiBinding: runtime ? binding as never : undefined,
          requestedAiBinding: runtime ? binding as never : undefined, secretManifest: [], runtimeSkillEntries: [], routineEnvContext: { env: null } },
        workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
          projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
          requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null } as never,
        environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null } as never,
        getLatestAgentConfigRevision: async () => null,
      } as never);
      // As resolveHeartbeatAdapterSession records it: only a managed run saves an AI identity with its session.
      if (runtime) prepared.sessionConfigMetadata.aiCredentialIdentity = runtime.sessionIdentity;
      const previous = typeof taskSession?.sessionParamsJson?.sessionId === "string" ? taskSession.sessionParamsJson.sessionId : null;
      // As resolveHeartbeatAdapterSession decides: a reset, or an identity that cannot resume the row, gets no session to resume.
      const kept = !prepared.resetTaskSession && prepared.taskSessionCredentialCompatible && previous !== null;
      const sessionId = kept ? previous! : randomUUID();
      await db.update(heartbeatRuns).set({ nativeSessionId: sessionId }).where(eq(heartbeatRuns.id, runId));
      const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: "identity-boot", generation: 1, leaseOwner: "identity-owner" };
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", controllerBootId: owner.bootId,
        controllerGeneration: owner.generation, leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) });
      const portBinding: PaperclipControlPlaneBinding = { companyId, agentId, issueId, runId, sessionId, completionContractId: contractId,
        completionContractSha256: "stale-contract", sourceInstanceId: runner, controlPlaneSourceInstanceId: control };
      // The publication context as runtime execution builds it, with session preparation's decision about the row it read.
      const context = { taskKey: issueId, adapterType: "paperclip_runner",
        sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ cwd: "/working" }, prepared.configuredModel, prepared.sessionConfigMetadata),
        ...(prepared.sessionConfigMetadata.sharedAudience ? { sharedAudience: prepared.sessionConfigMetadata.sharedAudience } : {}),
        staleTakeover: { lastRunId: taskSession?.lastRunId ?? null, identityCompatible: prepared.taskSessionCredentialCompatible === true },
      } as NativeTaskSessionPublicationContext;
      const snapshot: PersistedNativeSession = { backendKind: "mock", sessionId, identity: { companyId, agentId, issueId, runId, sessionId },
        providerSessionId: `provider-${sessionId}`, activeTurnId: null, pendingRuntimeRequests: [], goal: null,
        semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL };
      const port = new PaperclipControlPlanePort(db, portBinding, { taskSessionPublication: context, taskSessionPublicationOwner: owner });
      await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: snapshot.identity, sourceInstanceId: runner });
      await applyRunnerGoalPrpEvent(db, { ...portBinding, adapterType: "paperclip_runner" }, { eventType: "session.goal.snapshot",
        sourceInstanceId: runner, sourceRunId: runId, sourceSeq: 1, payload: { goal: null, workingNow: false } });
      await new PaperclipControlPlanePort(db, portBinding).completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT,
        terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: `turn-${runId}` });
      await port.checkpointSession(snapshot);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      return { kept, sessionId, outcome: (finished!.runnerProfileJson?.nativeTaskSessionPublication as { outcome?: string } | undefined)?.outcome };
    };
    return { run };
  }

  /** Runs `body` with a private Paperclip home, then releases every runtime it prepared. */
  async function withRealSelection(body: (cleanup: Array<() => Promise<void>>) => Promise<void>) {
    const home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-stale-takeover-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_INSTANCE_ID", "stale-takeover");
    const cleanup: Array<() => Promise<void>> = [];
    try {
      await body(cleanup);
    } finally {
      for (const release of cleanup) await release();
      vi.unstubAllEnvs();
      await rm(home, { recursive: true, force: true });
    }
  }

  // A -> B -> A through the real managed AI runtime and session preparation: on an organization grant, A holds a personal
  // credential, so B's run cannot resume A's session (taskSessionCredentialCompatible false) and starts fresh. Its publication
  // must not take A's row over, and A's next run must resume A's own session.
  it("keeps the writer's conversation when another person's run on the task could not resume it (A, B, A)", () => withRealSelection(async cleanup => {
    const task = await realSelectionTask(cleanup, { personalCredential: true });
    const a1 = await task.run("writer-a");
    const b = await task.run("commenter-b");
    const a2 = await task.run("writer-a");
    expect({ a1: a1.outcome, bKept: b.kept, b: b.outcome, a2Kept: a2.kept, a2Session: a2.sessionId === a1.sessionId })
      .toEqual({ a1: "published", bKept: false, b: "suppressed_newer", a2Kept: true, a2Session: true });
  }));

  // Managed -> unmanaged -> managed: A's run saves its session under A's AI identity. The environment then switches to the remote
  // machine's own authentication, so the next run has no managed identity: preparation calls it compatible (nothing to compare),
  // yet it starts fresh (the fingerprint differs). Its session carries no AI identity, so taking A's row over would leave A's
  // next managed run a row it rejects, and A's conversation would be lost.
  it("keeps the writer's conversation across a run with no managed AI identity (managed, unmanaged, managed)", () => withRealSelection(async cleanup => {
    const task = await realSelectionTask(cleanup, { personalCredential: true });
    const a1 = await task.run("writer-a");
    const hostAuth = await task.run("writer-a", { managed: false });
    const a2 = await task.run("writer-a");
    expect({ a1: a1.outcome, hostAuthKept: hostAuth.kept, hostAuth: hostAuth.outcome, a2Kept: a2.kept, a2Session: a2.sessionId === a1.sessionId })
      .toEqual({ a1: "published", hostAuthKept: false, hostAuth: "suppressed_newer", a2Kept: true, a2Session: true });
  }));

  // What must still work: a takeover whose identity is unchanged. Unmanaged to unmanaged after a configuration change, and two
  // people on a clean organization grant (nobody holds a personal credential): the fresh session takes the stale row over and the
  // next run continues it.
  it.each([
    { kind: "unmanaged to unmanaged", personalCredential: false, managed: false, second: "writer-a" },
    { kind: "clean organization sharing", personalCredential: false, managed: true, second: "commenter-b" },
  ])("a fresh session with the same identity takes the stale row over ($kind)", ({ personalCredential, managed, second }) =>
    withRealSelection(async cleanup => {
      const task = await realSelectionTask(cleanup, { personalCredential });
      const first = await task.run("writer-a", { managed });
      const changed = await task.run(second, { managed, config: { env: { STALE_TAKEOVER_MARK: "moved" } } });
      const next = await task.run("writer-a", { managed });
      expect({ first: first.outcome, changedKept: changed.kept, changed: changed.outcome, nextKept: next.kept,
        nextSession: next.sessionId === changed.sessionId })
        .toEqual({ first: "published", changedKept: false, changed: "published", nextKept: true, nextSession: true });
    }));
});
