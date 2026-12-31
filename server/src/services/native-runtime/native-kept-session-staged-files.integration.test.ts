import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, companyMemberships, completionContracts, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { getStorageService } from "../../storage/index.js";

// Only the provider session is replaced: it records the input the executor hands it and ends the run there.
const provider = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../../vendor/paperclip-runner/index.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>()),
  executeNativeSession: provider.execute,
}));

import { issueService } from "../issues.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// A kept native session opens with the compact continuation, not the task prompt. The files a person attached to the
// task are staged afresh for every run, at a path that run alone holds; the compact opening must name them too.
describe("a kept native session's compact opening and the task's staged files", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), userId = "board-user";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-kept-staged-files-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Kept staged files", issuePrefix: "KSF" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Kept agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model" } });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "member" });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  it.each(["compact", "whole, with changed settings"])("names the task's staged file in the opening of a monitor-due wake (%s)", async form => {
    const compact = form === "compact", NOTICE = "This is a Paperclip system notice, not a message from a person.";
    const issueId = randomUUID(), runId = randomUUID(), previousRunId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the bridge", description: "Compare with the screenshot.",
      status: "in_progress", workMode: "standard", assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId });
    const stored = await getStorageService().putFile({ companyId, namespace: `issues/${issueId}`, originalFilename: "bridge.png",
      contentType: "image/png", body: Buffer.from("bridge screenshot bytes") });
    await issueService(db).createAttachment({ issueId, issueCommentId: null, issueLevel: true, provider: stored.provider,
      objectKey: stored.objectKey, contentType: stored.contentType, byteSize: stored.byteSize, sha256: stored.sha256,
      originalFilename: stored.originalFilename, createdByUserId: userId });
    const context = { issueId, wakeReason: "issue_monitor_due", source: "issue.monitor", nextCheckAt: new Date().toISOString() };
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, responsibleUserId: userId, invocationSource: "automation", triggerDetail: "system", contextSnapshot: context }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: randomUUID() });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });

    const envelope = { version: 1 as const, objective: issue!.description!, messages: [], resumeDelta: { baseRunId: previousRunId, messages: [] } };
    const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId, contextSnapshot: context,
      executionContinuationPromise: Promise.resolve(envelope as never) });
    const task = { id: issueId, identifier: issue!.identifier, title: issue!.title, description: issue!.description, workMode: "standard" };
    const execution = buildNativeExecutionInput({
      companyId, runId, agentId, issue: task, taskPrompt: "Check the bridge against the screenshot.", resumedSession: true,
      previousTurn: compact ? { runId: previousRunId, task } : null, wakePayload: compact ? wake : { ...wake, settingsChangeNotice: NOTICE },
      workspace: { id: runId, cwd: await mkdtemp(path.join(tmpdir(), "kept-staged-files-")), repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, provider: "codex",
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    if (compact) expect(execution.continuationPrompt, "the kept session opens compact").toEqual(expect.any(String));
    else expect(execution.continuationPrompt).toBeUndefined();
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));

    let submitted: { input: { continuationPrompt?: string | null; resumedTaskPrompt?: string; task: { prompt: string } } } | null = null;
    provider.execute.mockReset().mockImplementation(async (args: never) => {
      submitted = args;
      throw new Error("fixture_stop_at_provider");
    });
    // Real native runs go through runnerd, the path that stages the run's files.
    await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, useRunnerd: true, backend: {
      descriptor: async () => { throw new Error("Unexpected provider call"); },
      openSession: async () => { throw new Error("Unexpected provider call"); },
    } }).catch(() => undefined);

    expect(submitted, "the executor reached the provider").not.toBeNull();
    const opening = submitted!.input;
    // The bootstrap names the staged file; so must the compact opening the kept session actually receives.
    expect(opening.task.prompt).toContain("bridge.png");
    const resumed = compact ? opening.continuationPrompt : opening.resumedTaskPrompt;
    expect(resumed).toContain("bridge.png");
    expect(resumed).toContain("staged for this run");
    // Fork: what changed in the settings is told to the conversation that goes on, never to a new one in its place.
    expect(resumed!.startsWith(NOTICE)).toBe(!compact);
    expect(opening.task.prompt).not.toContain(NOTICE);
  }, 60_000);
});
