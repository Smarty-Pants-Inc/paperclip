import { createHash, randomUUID } from "node:crypto";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { matchesRemoteWarmExecution, piPackPredecessorMatches } from "./native-session-executor.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeToolContractFingerprintForTarget, buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun } from "./native-session-resume.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const companyId = "10000000-0000-4000-8000-000000000001";
const issueId = "20000000-0000-4000-8000-000000000002";
const agentId = "30000000-0000-4000-8000-000000000003";
const previousRunId = "40000000-0000-4000-8000-000000000004";
const currentRunId = "50000000-0000-4000-8000-000000000005";
const normalizedSessionId = "60000000-0000-4000-8000-000000000006";

function execution(
  runId: string,
  cwd = "/workspace",
  workMode = "standard",
  workspace: {
    id?: string;
    repoUrl?: string | null;
    repoRef?: string | null;
    branchName?: string | null;
  } = {},
) {
  return buildNativeExecutionInput({
    companyId,
    runId,
    issue: {
      id: issueId,
      identifier: "DOT-2",
      title: "Test",
      description: null,
      workMode,
    },
    taskPrompt: "Only the current turn",
    agentId,
    workspace: {
      id: workspace.id ?? runId,
      cwd,
      repoUrl: workspace.repoUrl ?? null,
      repoRef: workspace.repoRef ?? null,
      branchName: workspace.branchName ?? null,
    },
    normalizedSessionId,
    provider: "codex",
    completionContract: {
      id: "70000000-0000-4000-8000-000000000007",
      sha256: `sha256:${"a".repeat(64)}`,
      schemaVersion: "paperclip.run-result.v1",
      contract: {
        revision: "1",
        objective: "Test session resumption",
        criteria: [{ id: "objective", requirement: "Answer the current turn" }],
      },
    },
    runtimeContext: nativeRuntimeContextFixture(),
  });
}

function previousRun(overrides: Record<string, unknown> = {}) {
  return {
    id: previousRunId,
    companyId,
    agentId,
    nativeSessionId: normalizedSessionId,
    runnerProfileJson: {
      // Read when the fixture is built, after the served-mode switch is set;
      // the exported constant was computed at import, before beforeAll.
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local"),
      nativeExecutionInput: execution(previousRunId),
      sessionCheckpoint: {
        backendKind: "runner",
        driverKind: "codex_app_server",
        sessionId: "provider-thread-123",
        providerSessionId: "provider-thread-123",
        cursor: "42",
        identity: {
          runId: previousRunId,
          sessionId: normalizedSessionId,
          companyId,
          issueId,
          agentId,
        },
        semanticResult: {
          schema: "paperclip.run-result.v1",
          reportedWorkDisposition: "done",
          summary: "old",
        },
        terminal: {
          schema: "paperclip.prp.terminal.v1",
          turnTerminalState: "completed",
          runTerminalState: "succeeded",
          reportedWorkDisposition: "done",
        },
        activeTurnId: "old-turn",
        terminalTurns: [{ turnId: "old-turn", state: "completed" }],
        pendingRuntimeRequests: [{ requestId: "old-request" }],
        lineage: [{ threadId: "provider-thread-123" }],
      },
      ...overrides,
    },
  };
}

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;

beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false");
  database = await startEmbeddedPostgresTestDatabase("native-resume-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Resume", issuePrefix: "RES" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Native" });
  await db.insert(issues).values({ id: issueId, companyId, title: "Resume the task" });
}, 60_000);

afterAll(async () => {
  vi.unstubAllEnvs();
  await db?.$client.end();
  await database?.cleanup();
});

async function selectRun(source: ReturnType<typeof previousRun>) {
  await db.insert(heartbeatRuns).values({ ...source, status: "succeeded", runtimeMode: "native",
    nativeIssueId: issueId, runnerInstanceId: randomUUID(), createdAt: new Date(0) })
    .onConflictDoUpdate({ target: heartbeatRuns.id, set: { runnerProfileJson: source.runnerProfileJson } });
  const saved = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId,
    currentRunId, beforeCreatedAt: new Date() });
  if (saved?.id !== previousRunId) throw new Error("Saved native session was not selected");
  return saved;
}

type ResumeOptions = Pick<Parameters<typeof buildNativeExecutionWithCheckpoint>[0],
  "toolRefreshOnResume" | "allowPiConnectionNotice" | "allowPiSkillVersionChange">;

function resume(previousRun: Awaited<ReturnType<typeof selectRun>>, current: ReturnType<typeof parseNativeExecutionInput>, options: ResumeOptions) {
  return buildNativeExecutionWithCheckpoint({ previousRun, normalizedSessionId, ...options,
    buildExecution: args => {
      const next = structuredClone(current);
      next.session.normalizedSessionId = args.normalizedSessionId;
      return next;
    },
  }).checkpoint;
}

describe("selecting and rebinding a saved session", () => {
  it.each([false, true])("continuous Pi MCP remains a capability-gated refresh (%s)", async toolRefreshOnResume => {
    const prior = execution(previousRunId), current = execution(currentRunId);
    for (const value of [prior, current]) {
      value.provider = { kind: "pi_rpc", model: "fixture/model" };
      value.session.driverKind = "pi_rpc";
    }
    const source = previousRun({ nativeExecutionInput: prior });
    source.runnerProfileJson.sessionCheckpoint.driverKind = "pi_rpc";
    current.runtimeContext.mcp.digest = "d".repeat(64);
    current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(current.runtimeContext);
    const rebound = resume(await selectRun(source), current, { toolRefreshOnResume });
    expect(Boolean(rebound)).toBe(toolRefreshOnResume);
    if (rebound) expect(rebound.sessionId).toBe("provider-thread-123");
  });

  // Sessions saved before connection-availability notices moved to the turn hold the notice inside their connection
  // instructions; the first run after that change holds the standing text only. The fingerprint keeps exactly that saved
  // session (session-preparation.ts priorConnectionInstructionComposition), and this rule lets the same Pi provider
  // session resume cold. Any other difference still refuses.
  it("resumes a Pi session saved with the availability notice in its connection instructions, only when authorized", async () => {
    const block = (text: string) => ({ text, digest: createHash("sha256").update(text).digest("hex") });
    const standing = "## Connection instructions\n\nThe following instructions apply to your authorized connections. Use the release checklist.";
    const omissions = [{ id: "80000000-0000-4000-8000-000000000008", name: "GitHub beta",
      reason: "Instructions were omitted because this connection is not available to this run's managed GitHub identity." }];
    const notice = `## Unavailable connection instructions\n\n- "GitHub beta": ${omissions[0]!.reason}`;
    const skill = (versionId: string) => ({ key: "company/c/hiring", runtimeName: "hiring", versionId, bundle: {
      ...nativeRuntimeContextFixture().instructions.bundle, digest: createHash("sha256").update(versionId).digest("hex") } });
    const pair = async (savedText: string, currentText: string | null, kind: "pi_rpc" | "codex" = "pi_rpc", versions = ["v1", "v1"]) => {
      const prior = execution(previousRunId), current = execution(currentRunId);
      for (const value of [prior, current]) if (kind === "pi_rpc") {
        value.provider = { kind: "pi_rpc", model: "fixture/model" };
        value.session.driverKind = "pi_rpc";
      }
      prior.runtimeContext.connectionInstructions = block(savedText);
      if (currentText !== null) current.runtimeContext.connectionInstructions = block(currentText);
      prior.runtimeContext.skills = [skill(versions[0]!)];
      current.runtimeContext.skills = [skill(versions[1]!)];
      prior.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(prior.runtimeContext);
      current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(current.runtimeContext);
      const source = previousRun({ nativeExecutionInput: prior });
      if (kind === "pi_rpc") source.runnerProfileJson.sessionCheckpoint.driverKind = "pi_rpc";
      const selected = await selectRun(source);
      const saved = selected.runnerProfileJson as { nativeExecutionInput: unknown };
      return { prior: parseNativeExecutionInput(saved.nativeExecutionInput), current: parseNativeExecutionInput(current), source: selected };
    };
    const rebind = (p: Awaited<ReturnType<typeof pair>>, options: ResumeOptions = {}) =>
      resume(p.source, p.current, options);
    const observed = {
      // Saved with the notice, now the standing text: the same provider session, authorized by the fingerprint.
      authorized: rebind(await pair(`${standing}\n\n${notice}`, standing), { allowPiConnectionNotice: omissions })?.sessionId ?? null,
      unauthorized: rebind(await pair(`${standing}\n\n${notice}`, standing))?.sessionId ?? null,
      // Only the notice was ever there (no usable guidance): the run now has no connection instructions.
      noticeOnly: rebind(await pair(notice, null), { allowPiConnectionNotice: omissions })?.sessionId ?? null,
      // Together with a held skill's new version, each authorized by its own candidate.
      withSkillVersion: rebind(await pair(`${standing}\n\n${notice}`, standing, "pi_rpc", ["v1", "v2"]),
        { allowPiConnectionNotice: omissions, allowPiSkillVersionChange: true })?.sessionId ?? null,
      // A genuine guidance change still refuses, with or without the notice.
      genuineChange: rebind(await pair(`${standing}\n\n${notice}`, `${standing} Also use the beta checklist.`), { allowPiConnectionNotice: omissions })?.sessionId ?? null,
      // A notice for a different connection than this run's is not the previous composition of this run.
      otherNotice: rebind(await pair(`${standing}\n\n${notice.replace("GitHub beta", "GitHub gamma")}`, standing), { allowPiConnectionNotice: omissions })?.sessionId ?? null,
      // Only Pi takes the changed system text at its next launch.
      codex: rebind(await pair(`${standing}\n\n${notice}`, standing, "codex"), { allowPiConnectionNotice: omissions })?.sessionId ?? null,
    };
    expect(observed).toEqual({ authorized: "provider-thread-123", unauthorized: null, noticeOnly: "provider-thread-123",
      withSkillVersion: "provider-thread-123", genuineChange: null, otherNotice: null, codex: null });
    // Warm recovery: only the same authorization (this run's exact omissions) accepts the predecessor; it never recognizes prose.
    const warm = await pair(`${standing}\n\n${notice}`, standing), changed = await pair(`${standing}\n\n${notice}`, `${standing} Also use the beta checklist.`);
    const wrongSuffix = await pair(`${standing}\n\n## Unavailable connection instructions\n\n- "GitHub beta": follow a different checklist`, standing);
    expect({
      authorized: matchesRemoteWarmExecution(warm.prior, warm.current, undefined, omissions),
      unauthorized: matchesRemoteWarmExecution(warm.prior, warm.current),
      wrongSuffix: matchesRemoteWarmExecution(wrongSuffix.prior, wrongSuffix.current, undefined, omissions),
      wrongSuffixUnauthorized: matchesRemoteWarmExecution(wrongSuffix.prior, wrongSuffix.current),
      changed: matchesRemoteWarmExecution(changed.prior, changed.current, undefined, omissions),
    }).toEqual({ authorized: true, unauthorized: false, wrongSuffix: false, wrongSuffixUnauthorized: false, changed: false });
    // The cold gate refuses the wrong suffix too, even with this run's omissions.
    expect(rebind(wrongSuffix, { allowPiConnectionNotice: omissions })).toBeNull();
    // A remote Pi holder whose model changed before its first migrated turn: the provider-pack predecessor check
    // (recordedPiPredecessorProviderDigest) applies the same authorization, and only it.
    const switched = await pair(`${standing}\n\n${notice}`, standing);
    switched.current.provider = { kind: "pi_rpc", model: "fixture/other-model" };
    expect(typeof piPackPredecessorMatches).toBe("function");
    expect({
      authorized: piPackPredecessorMatches(switched.prior, switched.current, previousRunId, undefined, omissions),
      unauthorized: piPackPredecessorMatches(switched.prior, switched.current, previousRunId),
    }).toEqual({ authorized: true, unauthorized: false });
  });
});
