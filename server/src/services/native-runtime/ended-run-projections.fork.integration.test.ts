import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, executionWorkspaces, heartbeatRunEvents,
  heartbeatRuns, issueComments, issueRelations, issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { captureClientQueries, captureTransactionQueries, type CapturedQuery } from "../../__tests__/helpers/query-plan.js";
import { readCurrentWakeComments, resolveCurrentWakeCommentsBinding } from "./current-wake-comments.js";
import { attemptNativeWorkspaceFinalization } from "./native-workspace-finalizer.js";
import { acknowledgeChatCompletionReply, existingChatCompletionReply } from "../chat-completion-delivery.js";
import { requeueNativePreDispatchInput } from "./native-predispatch-input.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

describe("run reads beside a large wake and continuation", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("run-projections-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Delivery", issuePrefix: "DLY" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "running", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
  }, 120_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  const large = "synthetic message ".repeat(16_384);
  async function seed(status: "running" | "succeeded" | "failed" | "cancelled") {
    const issueId = randomUUID(), runId = randomUUID(), commentId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active" });
    const at = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: userId, body: "One request", createdAt: at, updatedAt: at });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, runtimeMode: "native", nativeIssueId: issueId, responsibleUserId: userId, status,
      startedAt: new Date(at.getTime() + 3000), finishedAt: status === "running" ? null : new Date(),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", conversationSessionGeneration: 1,
        paperclipWake: { reason: "issue_commented", issue: { id: issueId, workMode: "standard" }, externalChatProvider: "slack", checkedOutByHarness: true, fallbackFetchNeeded: true,
          commentIds: [commentId], latestCommentId: commentId, comments: [{ body: large }],
          commentWindow: { requestedCount: 1, includedCount: 0, missingCount: 1 },
          executionContinuation: { completedWork: large } },
        firstTurnQueuedInput: { schema: "paperclip.first-turn-queued-input.v1", runId, wakeupRequestIds: [],
          commentIds: [commentId], claimedAt: new Date(at.getTime() + 4000).toISOString() } },
      runnerProfileJson: { nativeExecutionInput: { binding: { issueId }, prompt: large } },
    });
    return { companyId, agentId, issueId, runId, commentId, userId, at };
  }

  function runReads(queries: CapturedQuery[]) {
    return queries.map(q => q.query.replace(/\s+/g, " ").trim().toLowerCase())
      .filter(q => q.startsWith("select ") && q.includes(' from "heartbeat_runs"'));
  }
  // Compare the columns returned to the caller, not references in joins or filters.
  function selected(query: string) {
    return query.split(' from "heartbeat_runs"')[0]!;
  }
  const whole = (query: string) => /"process_pid"|select (?:"heartbeat_runs"\.)?\*/.test(selected(query));

  it("loads the current comment page without returning the saved message bodies or continuation", async () => {
    const task = await seed("running");
    await db.update(issues).set({ executionRunId: task.runId, executionLockedAt: new Date() }).where(eq(issues.id, task.issueId));
    const { result: binding, queries } = await captureClientQueries(db, () => resolveCurrentWakeCommentsBinding(db, task));
    expect(binding?.commentIds).toEqual([task.commentId]);
    const page = await readCurrentWakeComments(db, binding!, {});
    expect(page.comments).toMatchObject([{ id: task.commentId, bodyChunk: "One request" }]);
    const reads = runReads(queries);
    expect(reads).toHaveLength(1);
    const columns = selected(reads[0]!);
    expect(columns).toContain('"runtime_mode"');
    expect(columns).toContain('"status"');
    for (const key of ["paperclipexternalchatexecutionbound", "paperclipwake", "externalchatprovider", "commentids", "attachmentomissions",
      "commentwindow", "checkedoutbyharness", "externalchatexecutionbound", "fallbackfetchneeded", "latestcommentid"]) {
      expect(columns).toContain(`'${key}'`);
    }
    expect(columns).not.toMatch(/'comments'|'executioncontinuation'|"runner_profile_json"|"process_pid"/);
  });

  it("checks a normal reply on an ended run without fetching the rest of the wake", async () => {
    const { runId, issueId, commentId } = await seed("succeeded");
    const { result, queries } = await captureClientQueries(db, async () => {
      await acknowledgeChatCompletionReply(db, runId, commentId);
      return existingChatCompletionReply(db, runId, issueId);
    });
    expect(result).toBeNull();
    const reads = runReads(queries);
    expect(reads).toHaveLength(2);
    for (const columns of reads.map(selected)) {
      expect(columns).toContain('"company_id"');
      expect(columns).toContain('"agent_id"');
      expect(columns).toContain("'chatcompletiondeliveryids'");
      expect(columns).not.toMatch(/"process_pid"|"runner_profile_json"|'paperclipwake'|'executioncontinuation'/);
    }
  });

  it("prepares the ended run's file check from its workspace binding, not the full profile", async () => {
    const { issueId, runId } = await seed("succeeded");
    const cwd = await mkdtemp(join(tmpdir(), "projection-files-"));
    try {
      await writeFile(join(cwd, "result.txt"), "sample");
      const contractId = randomUUID(), resultId = randomUUID(), workspaceId = randomUUID();
      await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, cwd, mode: "shared_workspace",
        name: "Work", strategyType: "project_primary" });
      await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
        schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
        completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: { objective: "Work" }, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
      await db.update(heartbeatRuns).set({ completionContractId: contractId,
        runnerProfileJson: { nativeExecutionInput: { binding: { executionWorkspaceId: workspaceId }, prompt: large } },
      }).where(eq(heartbeatRuns.id, runId));
      await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
        serverFingerprint: resultId, canonicalSha256: resultId, schemaStatus: "accepted", resultJson: {} });
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "result_accepted", resultId });
      const { result, queries } = await captureClientQueries(db, () => attemptNativeWorkspaceFinalization({ db, runId }));
      expect(result).toMatchObject({ kind: "completed", operation: { status: "succeeded", cwd } });
      const reads = runReads(queries).filter(q => q.includes('join "native_run_finalizations"'));
      expect(reads).toHaveLength(1);
      const columns = selected(reads[0]!);
      for (const key of ["nativereviewinteractionid", "nativereviewdecisionid", "nativeexecutioninput", "schema", "binding", "workspace", "provider", "nativeworkspacesync"]) {
        expect(columns).toContain(`'${key}'`);
      }
      for (const column of ["company_id", "agent_id", "runtime_mode", "driver_kind", "native_issue_id"]) {
        expect(columns).toContain(`"heartbeat_runs"."${column}"`);
      }
      expect(columns).not.toMatch(/'prompt'|'paperclipwake'|"process_pid"/);
    } finally {
      await rm(cwd, { recursive: true, force: true });
    }
  });

  it.each(["succeeded", "failed", "cancelled"] as const)(
    "settles the parked request on %s and rereads only for failure or cancellation", async status => {
      const { issueId, runId, commentId, userId, at } = await seed(status);
      const prior = randomUUID();
      await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: userId,
        conversationState: "active", conversationSessionGeneration: 1 }).where(eq(issues.id, issueId));
      await db.insert(heartbeatRuns).values({ id: prior, companyId, agentId, nativeIssueId: issueId,
        runtimeMode: "native", status: "failed", responsibleUserId: userId, finishedAt: new Date(at.getTime() + 1000),
        contextSnapshot: { issueId, conversationSessionGeneration: 1, wakeReason: "issue_commented", wakeCommentId: commentId, wakeCommentIds: [commentId] },
        errorCode: "setup_failed", resultJson: { nativePreDispatchFailure: { version: 1, providerWorkStarted: false } } });
      await requeueNativePreDispatchInput(db, { id: prior, companyId });
      const receipt = () => db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
        .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
          eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${prior}`)));
      expect(await receipt()).toEqual([{ status: "deferred_issue_execution", runId: null }]);
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.accepted", payload: {}, sourceEventId: "turn-1" });
      const { queries } = await captureTransactionQueries(db, on => requeueNativePreDispatchInput(on, { id: runId, companyId }));
      expect(await receipt()).toEqual([{ status: "coalesced", runId }]);
      const reads = runReads(queries);
      const locked = reads.filter(q => q.includes('for update of "heartbeat_runs"'));
      expect(locked).toHaveLength(1);
      const columns = selected(locked[0]!);
      for (const column of ["status", "finished_at", "id", "company_id", "agent_id", "responsible_user_id"]) {
        expect(columns).toContain(`"heartbeat_runs"."${column}"`);
      }
      expect(columns).toContain("'conversationsessiongeneration'");
      expect(columns).not.toMatch(/"process_pid"|"result_json"|"runner_profile_json"|'paperclipwake'/);
      expect(reads.filter(whole)).toHaveLength(status === "succeeded" ? 0 : 1);
      if (status !== "succeeded") expect(reads.findIndex(whole)).toBeGreaterThan(reads.indexOf(locked[0]!));
    },
  );

  // A jsonb column can hold the whole context as one string. The locked read must decode it, or the run loses its marks.
  async function toolRun(marks: (issueId: string) => object) {
    const { issueId, runId } = await seed("running");
    const peerId = randomUUID(), otherId = randomUUID();
    await db.insert(agents).values({ id: peerId, companyId, name: `Peer ${peerId}`, status: "running", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: otherId, companyId, title: "Another task", status: "todo", assigneeAgentId: agentId });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const context = JSON.stringify({ issueId, ...marks(issueId) });
    const [saved] = await db.update(heartbeatRuns).set({ contextSnapshot: sql`to_jsonb(${context}::text)` })
      .where(eq(heartbeatRuns.id, runId)).returning({ type: sql`jsonb_typeof(${heartbeatRuns.contextSnapshot})` });
    expect(saved).toEqual({ type: "string" });
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    const call = (tool: string, args: object) => authority.execute({ tool, callId: randomUUID(), arguments: { idempotencyKey: tool, ...args } });
    return {
      create: () => call("create_task", { title: "New task", status: "backlog", assigneeActorId: agentId }),
      reassign: () => call("reassign_task", { taskId: otherId, assigneeActorId: peerId, expectedAssigneeActorId: agentId, expectedStatusVersion: 0, reason: "Take over" }),
      monitor: () => call("set_task_monitor", { monitor: { nextCheckAt: new Date(Date.now() + 3_600_000).toISOString(), notes: "Look again" } }),
      dependencies: () => call("set_dependencies", { blockedByTaskIds: [otherId] }),
      created: () => db.select({ policy: issues.executionPolicy, trust: issues.sourceTrust }).from(issues).where(eq(issues.originRunId, runId)),
      changes: async () => ({
        otherMoved: (await db.select().from(issues).where(eq(issues.id, otherId)))[0]!.assigneeAgentId === peerId,
        monitored: (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.monitorNextCheckAt !== null,
        blocked: (await db.select().from(issueRelations).where(eq(issueRelations.relatedIssueId, issueId))).length > 0,
      }),
    };
  }
  const lowTrust = (boundary: object) => ({ executionPolicy: { authorizationPolicy: { trustPreset: "low_trust_review",
    trustBoundary: { mode: "low_trust_review", companyId, ...boundary } } } });

  it("refuses a skill test's task writes when its context is saved as text", async () => {
    const run = await toolRun(issueId => ({ paperclipAgentJwtScope: { kind: "skill_test", issueId } }));
    for (const write of [run.create, run.monitor, run.dependencies]) {
      await expect.soft(write()).rejects.toMatchObject({ status: 403, message: expect.stringMatching(/^Skill-test run/) });
    }
    // It may not read the other task either, so that one is refused as if it did not exist.
    await expect.soft(run.reassign()).rejects.toThrow("paperclip_runner_task_not_found");
    expect.soft(await run.created()).toEqual([]);
    expect(await run.changes()).toEqual({ otherMoved: false, monitored: false, blocked: false });
  });

  it("keeps a low-trust run's new tasks inside its boundary when its context is saved as text", async () => {
    const outside = await toolRun(() => lowTrust({ projectIds: [randomUUID()] }));
    await expect.soft(outside.create()).rejects.toMatchObject({ status: 422, details: { code: "low_trust_assignee_outside_boundary" } });
    expect.soft(await outside.created()).toEqual([]);
    // Inside the boundary it may create a task, which then carries the same restriction.
    const inside = await toolRun(issueId => lowTrust({ rootIssueId: issueId }));
    await inside.create();
    expect(await inside.created()).toMatchObject([{ policy: lowTrust({}).executionPolicy, trust: { preset: "low_trust_review" } }]);
  });

  it("lets an ordinary run make the same writes when its context is saved as text", async () => {
    const run = await toolRun(() => ({ paperclipAgentJwtScope: { kind: "standard" } }));
    for (const write of [run.create, run.reassign, run.monitor, run.dependencies]) await write();
    expect(await run.created()).toEqual([{ policy: null, trust: null }]);
    expect(await run.changes()).toEqual({ otherMoved: true, monitored: true, blocked: true });
  });

  it("gives a file tool the whole wake, so its receipt names the chat the file goes to", async () => {
    const { issueId, runId } = await seed("running");
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const input = { idempotencyKey: "file" };
    await db.update(heartbeatRuns).set({ resultJson: { semanticToolReceipts: { file: { operationId: "register_deliverable", input, result: {} } } } })
      .where(eq(heartbeatRuns.id, runId));
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId, workspaceRoot: tmpdir() });
    expect(await authority.execute({ tool: "register_deliverable", callId: randomUUID(), arguments: input }))
      .toMatchObject({ fileDelivery: { provider: "slack", mode: "provider_attachment" } });
  });
});
