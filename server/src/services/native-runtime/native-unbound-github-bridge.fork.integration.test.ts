import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  completionContracts,
  createDb,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  toolApplications,
  toolConnectionInstalls,
  toolConnections,
} from "@paperclipai/db";
import type { NativeExecutionInputV1, PrpStructuredRunResult, PrpTerminalState } from "@paperclipai/paperclip-runner";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT } from "../../vendor/paperclip-runner/testing.js";
import { resolveManagedGitHubIdentitySelection } from "../git-credentials.js";

const provider = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../../vendor/paperclip-runner/index.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>()),
  executeNativeSession: provider.execute,
}));
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";

// RED reproducer: a native session whose agent has no GitHub grant/binding
// still starts the native-github callback bridge and polls its sandbox queue.
// The fake runner is a real command runner pointed at a temporary "sandbox"
// directory, so the bridge code, queue files and worker poll loop are real.
describe("native session for an agent with no GitHub binding", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();
  const boardUserId = "board-user";
  const roots: string[] = [];

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-unbound-github-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Unbound GitHub bridge", issuePrefix: "UGB" });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Worker",
      status: "active",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model" },
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: boardUserId,
      status: "active",
      membershipRole: "member",
    });
    // The company has a GitHub connection installed company-wide, so the run
    // admission reports managedGitHub=true, but no grant or binding exists for
    // this agent. This is the "configured but no identity for the run" state.
    const applicationId = randomUUID();
    const connectionId = randomUUID();
    await db.insert(toolApplications).values({
      id: applicationId,
      companyId,
      name: "GitHub",
      type: "mcp_http",
    });
    await db.insert(toolConnections).values({
      id: connectionId,
      companyId,
      applicationId,
      name: "GitHub",
      uid: "github-company-install",
      transport: "mcp_remote",
      status: "active",
      enabled: true,
      config: { sourceTemplateKey: "github" },
    });
    await db.insert(toolConnectionInstalls).values({
      companyId,
      connectionId,
      targetType: "company",
      targetId: companyId,
    });
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  afterEach(async () => {
    provider.execute.mockReset();
    for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
  });

  it("does not start the GitHub bridge or poll its queue when the agent has no grant", async () => {
    const root = await mkdtemp(join(tmpdir(), "native-unbound-github-root-"));
    roots.push(root);
    const issueId = randomUUID();
    const runId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Unbound GitHub task",
      status: "in_progress",
      workMode: "standard",
      assigneeAgentId: agentId,
      createdByUserId: boardUserId,
      responsibleUserId: boardUserId,
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      responsibleUserId: boardUserId,
      contextSnapshot: { issueId },
    });
    const selection = await resolveManagedGitHubIdentitySelection(db, companyId, {
      agentId,
      responsibleUserId: boardUserId,
    });
    expect(selection).toMatchObject({
      configured: true,
      error: "No managed GitHub identity is available for this run",
    });
    expect(selection.grant).toBeUndefined();

    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [run] = await db.update(heartbeatRuns).set({
      status: "running",
      runtimeMode: "native",
      nativeIssueId: issueId,
      startedAt: new Date(),
    }).where(eq(heartbeatRuns.id, runId)).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: randomUUID() });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const contractInput = buildNativeCompletionContract(issue, { revision: contract.revision });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: issue.title, description: null, prompt: "Complete the task.", workMode: "standard" },
      workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
      session: {
        normalizedSessionId: native.normalizedSessionId,
        driverKind: "codex_app_server",
        protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      },
      completionContract: {
        id: contract.id,
        sha256: contract.canonicalSha256,
        schemaVersion: "paperclip.completion-contract.v1",
        contract: contractInput,
      },
      interactionResponses: [],
      credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({
      runnerProfileJson: { nativeExecutionInput: execution },
    }).where(eq(heartbeatRuns.id, runId));

    const commands: string[] = [];
    const startedAt = Date.now();
    const runner = {
      execute: async (input: { command: string; args?: string[]; cwd?: string; env?: Record<string, string>; stdin?: string }) => {
        const commandLine = [input.command, ...(input.args ?? [])].join(" ");
        commands.push(commandLine);
        const commandStartedAt = new Date().toISOString();
        const child = promisify(execFile)(input.command, input.args ?? [], {
          cwd: input.cwd ?? root,
          env: { ...process.env, ...input.env },
          timeout: 15_000,
          maxBuffer: 4 * 1024 * 1024,
        });
        child.child.stdin?.on("error", () => undefined);
        child.child.stdin?.end(input.stdin ?? "");
        try {
          const result = await child;
          return {
            ...result,
            exitCode: 0,
            signal: null,
            timedOut: false,
            pid: child.child.pid ?? null,
            startedAt: commandStartedAt,
          };
        } catch (error) {
          const failure = error as { code?: number | string; signal?: string | null; stdout?: string; stderr?: string };
          return {
            exitCode: typeof failure.code === "number" ? failure.code : 1,
            signal: failure.signal ?? null,
            timedOut: false,
            stdout: failure.stdout ?? "",
            stderr: failure.stderr ?? String(error),
            pid: child.child.pid ?? null,
            startedAt: commandStartedAt,
          };
        }
      },
    } as unknown as CommandManagedRuntimeRunner;

    const observation = new Promise<void>((resolve) => setTimeout(resolve, 10_000));
    const unexpected = async () => { throw new Error("Unexpected backend call"); };
    provider.execute.mockImplementation(async (options: {
      controlPlane: {
        openRun: (input: unknown) => Promise<unknown>;
        completeRun: (input: unknown) => Promise<unknown>;
      };
    }) => {
      await options.controlPlane.openRun({
        identity: { companyId, issueId, runId, agentId, sessionId: native.normalizedSessionId },
        backendKind: "mock",
        sourceInstanceId: native.runnerInstanceId,
      });
      await observation;
      const terminal: PrpTerminalState = {
        schema: "paperclip.prp.terminal.v1",
        turnTerminalState: "completed",
        runTerminalState: "succeeded",
        reportedWorkDisposition: "done",
      };
      const result: PrpStructuredRunResult = {
        ...CONTROL_PLANE_CONFORMANCE_RESULT,
        reportedWorkDisposition: "done",
        summary: "done",
        completionClaim: {
          contractRevision: contractInput.revision,
          objectiveSatisfied: true,
          criteria: contractInput.criteria.map(criterion => ({
            criterionId: criterion.id,
            status: "satisfied" as const,
            evidenceRefs: [],
          })),
          remainingWork: [],
        },
        evidence: [],
        verification: [],
        attentionRequests: [],
      };
      await options.controlPlane.completeRun({ result, terminal, turnId: native.turnId });
      return {
        result,
        terminal,
        turnId: native.turnId,
        normalizedSessionId: native.normalizedSessionId,
        providerSessionId: "fixture-session",
        driverKind: "codex_app_server",
        driverVersion: "fixture",
        nativeEventCount: 0,
        highestContiguousSourceSeq: 0,
        usage: null,
      };
    });

    await executePaperclipNativeSession({
      db,
      execution,
      runnerInstanceId: native.runnerInstanceId,
      managedGitHub: selection.configured,
      backend: { descriptor: unexpected, openSession: unexpected } as never,
      runnerEnvironment: { PATH: process.env.PATH ?? "/usr/bin:/bin" },
      runnerExecutionTarget: {
        kind: "remote",
        transport: "sandbox",
        environmentId: randomUUID(),
        leaseId: randomUUID(),
        providerKey: "fixture",
        remoteCwd: root,
        streamRunLogs: false,
        effectiveCapabilities: {
          reusableLeases: true,
          nativeSyncIn: false,
          nativeSyncOut: false,
          persistentProcessSessions: false,
          independentControlCommands: true,
          incrementalSessionOutput: false,
          concurrentSyncOperations: false,
          duplexCommandStream: false,
          runnerWebSocketIngress: false,
        },
        sandboxLeaseAcquisition: { outcome: "created", providerLeaseId: "fixture-sandbox" },
        runner,
      } as never,
    });

    const elapsedMs = Date.now() - startedAt;
    const bridgeStartCommands = commands.filter((command) =>
      command.includes("paperclip-bridge") && command.includes("ready.json"));
    const pollCommands = commands.filter((command) =>
      command.includes("paperclip-bridge/queue/requests") && command.includes('basename "$file"'));
    console.log(JSON.stringify({
      elapsedMs,
      commands: commands.length,
      bridgeStarted: bridgeStartCommands.length > 0,
      bridgeStartCommandCount: bridgeStartCommands.length,
      pollsOver10s: pollCommands.length,
    }));
    expect({
      bridgeStarted: bridgeStartCommands.length > 0,
      pollsOver10s: pollCommands.length,
    }).toEqual({
      bridgeStarted: false,
      pollsOver10s: 0,
    });
  }, 120_000);
});
