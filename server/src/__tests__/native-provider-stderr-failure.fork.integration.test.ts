// test-budget:allow-standalone-db: fork-only RED for the Runner stderr provider-failure line; the owning finalizer suite is upstream and fork cases may not extend it
// Fork: when the Runner exits non-zero and its stderr names the provider failure
// ("Codex provider failed: ..."), the failed turn's message and the continuation
// carry the last matching line, redacted and cut to 300 characters. No stderr,
// non-matching stderr, or an already-classified failure stays unchanged.
// Real PostgreSQL, the real control-plane port, the real finalizer, arbiter and
// committer; the fake Runner is a real child process with real stderr.
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns, issues,
  nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { NativeSessionDiagnostics } from "../services/native-runtime/native-session-diagnostics.js";

/** A real fake Runner: writes the given stderr and exits non-zero. */
function fakeRunnerStderr(stderr: string): string {
  expect(stderr).not.toBe("");
  const directory = mkdtempSync(join(tmpdir(), "fake-provider-runner-"));
  const binary = join(directory, "paperclip-runnerd");
  writeFileSync(binary, '#!/bin/sh\nprintf "%s" "$FAKE_RUNNER_STDERR" >&2\nexit 7\n', { mode: 0o700 });
  try {
    const result = spawnSync(binary, [], { encoding: "utf8", timeout: 5_000,
      env: { ...process.env, FAKE_RUNNER_STDERR: stderr } });
    expect(result.status).toBe(7);
    expect(result.stderr).toBe(stderr);
    return result.stderr;
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

/** The production diagnostics channel reads the fake Runner's stderr as the transport reports it. */
function recordRunnerStderr(stderr: string): string | null {
  const owner = { companyId: randomUUID(), sessionScope: randomUUID(), runId: randomUUID() };
  const diagnostics = new NativeSessionDiagnostics(owner, owner, () => undefined, () => undefined);
  const lease = diagnostics.activate(owner);
  try {
    diagnostics.record(`[paperclip-runner] runnerd diagnostic: ${fakeRunnerStderr(stderr)}\n`);
    return (lease as unknown as { providerFailureLineObserved?: () => string | null })
      .providerFailureLineObserved?.() ?? null;
  } finally {
    lease.retire();
  }
}

describe("the Runner's own stderr names why a provider failed (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-provider-stderr-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Reviewer", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Provider stderr", issuePrefix: "PSE", defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Shipping worker", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model" } });
  }, 180_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  /** One failed Codex turn, its result, the Runner stderr evidence, then the real finalizer, arbiter and committer. */
  async function failedTurn(options: { stderr?: string; error?: string | null } = {}) {
    const issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID(), contractId = randomUUID();
    const contractSha256 = `contract-${contractId}`, turnId = `turn-${runId}`;
    const revision = CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim.contractRevision;
    await db.insert(issues).values({ id: issueId, companyId, title: "Run the provider turn", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "provider-stderr", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision, objective: "Run the provider turn", criteria: [{ id: "objective", requirement: "Complete the task" }] },
      canonicalSha256: contractSha256, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", driverKind: "codex_app_server",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId, completionContractId: contractId,
      completionContractSha256: contractSha256,
      contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: "issue_assigned" } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId, completionContractId: contractId,
      completionContractSha256: contractSha256, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: "provider-stderr-test" });
    await port.openRun({ identity: { companyId, agentId, issueId, runId, sessionId }, backendKind: "mock", sourceInstanceId: runnerInstanceId });
    const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "needs_review" as const,
      summary: "The provider turn failed before it finished.",
      completionClaim: { contractRevision: revision, objectiveSatisfied: false,
        criteria: [{ criterionId: "objective", status: "unknown" as const, evidenceRefs: [] }],
        remainingWork: [{ description: "Run the provider turn", blocksCompletion: true }] },
      evidence: [], verification: [], attentionRequests: [] };
    const terminal = { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "failed" as const, runTerminalState: "failed" as const,
      reportedWorkDisposition: "needs_review" as const };
    await port.completeRun({ result, terminal, turnId, callerResultId: `${runId}:result` });
    const observed = options.stderr === undefined ? null : recordRunnerStderr(options.stderr);
    await db.update(heartbeatRuns).set({ status: "failed",
      error: options.error === undefined ? "Native session failed" : options.error, errorCode: null,
      resultJson: observed ? { nativeProviderFailureLine: observed } : {} })
      .where(eq(heartbeatRuns.id, runId));
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const wake = wakes.find(row => {
      const context = ((row.payload as Record<string, unknown> | null)?._paperclipWakeContext ?? {}) as Record<string, unknown>;
      return ((context.nativeStatusRetry as Record<string, unknown> | undefined)?.sourceRunId) === runId;
    });
    const context = ((wake?.payload as Record<string, unknown> | null)?._paperclipWakeContext ?? {}) as Record<string, unknown>;
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return { run: run!, context, decision: decision!, finalization: finalization!, observed };
  }

  it("carries the last matching stderr line in the failed turn and the continuation", async () => {
    const cause = "Codex emitted invalid JSON-RPC: unexpected token at line 1";
    const { run, context, observed } = await failedTurn({ stderr:
      `paperclip-runnerd: starting turn\nCodex provider failed: earlier cause\nCodex provider failed: ${cause}\n` });
    expect(observed).toBe(`Codex provider failed: ${cause}`);
    expect(run.error).toContain(`provider failed: ${cause}`);
    expect(run.error).toContain("Native session failed");
    expect(run.errorCode).toBe("native_run_failed");
    expect(context.nativeStatusRetry).toMatchObject({ cause: "native_run_failed", summary: run.error });
    expect(JSON.stringify(context.nativeStatusRetry)).toContain(`provider failed: ${cause}`);
  }, 120_000);

  it("redacts a token in the stderr line and cuts it to 300 characters", async () => {
    const token = "sk-proj-abcdefghijklmnopqrstuvwxyz0123456789";
    const longCause = `rejected credential ${token} ${"x".repeat(600)}`;
    const { run, context, observed } = await failedTurn({ stderr: `Codex provider failed: ${longCause}\n` });
    expect(observed).toMatch(/^Codex provider failed: /);
    expect(observed!.length).toBe(300);
    expect(observed).not.toContain(token);
    expect(observed).toContain("REDACTED");
    expect(run.error).toContain(observed!);
    expect(run.error).not.toContain(token);
    expect(context.nativeStatusRetry).toMatchObject({ summary: run.error });
  }, 120_000);

  it("keeps today's message with no stderr", async () => {
    const { run, context, observed } = await failedTurn({});
    expect(observed).toBeNull();
    expect(run.error).toBe("Native session failed");
    expect(run.errorCode).toBe("native_run_failed");
    expect(context.nativeStatusRetry).toMatchObject({ cause: "native_run_failed", summary: "Native session failed" });
  }, 120_000);

  it("does not use a non-matching stderr line", async () => {
    const { run, context, observed } = await failedTurn({ stderr: "warning: unrelated stderr chatter\n" });
    expect(observed).toBeNull();
    expect(run.error).toBe("Native session failed");
    expect(run.error).not.toContain("unrelated stderr chatter");
    expect(JSON.stringify(context)).not.toContain("unrelated stderr chatter");
  }, 120_000);
});
