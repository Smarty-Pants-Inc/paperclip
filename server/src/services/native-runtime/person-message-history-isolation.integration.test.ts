import { randomUUID } from "node:crypto";
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, chatConversations, chatEndpoints, companies,
  chatExternalPrincipals, chatIdentityLinks, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations, toolApplications, toolConnections, type Db } from "@paperclipai/db";
import { fakeCodexAppServer, nativeRestartFixture } from "../../__tests__/helpers/native-restart-fixture.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../heartbeat.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";

// Run the normal driver and Rust runnerd against the bundled local protocol provider. Its request log is the
// receiving end of dispatch, not the context the scheduler intended to send. Never route synthetic input off-box.
function dispatchToLocalRunner(db: Db, root: string): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    const { companyId, runId } = execution.binding;
    const normalizedSessionId = execution.session.normalizedSessionId;
    if (!normalizedSessionId) throw new Error("Missing selected session");
    const directory = join(root, normalizedSessionId);
    const ready = (async () => {
      const [run] = await db.select({ runnerInstanceId: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      if (!run.runnerInstanceId) throw new Error("Missing admitted Runner");
      const home = join(directory, "home");
      await mkdir(home, { recursive: true });
      const resultFile = join(directory, "result.json");
      const { revision, criteria } = execution.completionContract.contract;
      await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
        summary: "Completed the synthetic task.", completionClaim: { contractRevision: revision, objectiveSatisfied: true,
          criteria: criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      const environment = { CODEX_HOME: home, PATH: process.env.PATH };
      const bundle = createRunnerdCodexTransport({
        runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer,
        codexArgs: ["--state-file", join(directory, "provider.json"), "--request-log", join(directory, "requests.jsonl"),
          "--durable-turn-ids", "--unique-thread-id", "--require-existing-resume-state", "--terminal-result-file", resultFile],
        stateDirectory: directory, environment, sourceCodexHome: home,
        ...("runtimeContext" in execution ? { runtimeContext: execution.runtimeContext, runnerRuntimeContext: execution.runtimeContext } : {}),
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
        prpIdentity: { runnerInstanceId: run.runnerInstanceId, environmentLeaseId: `lease-${normalizedSessionId}`,
          normalizedSessionId, runId, turnId: randomUUID(), itemId: randomUUID() },
        controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
      });
      return createNativeSessionBackend(execution, { runnerInstanceId: run.runnerInstanceId, environment,
        codexTransportFactory: () => bundle.transport });
    })();
    return {
      descriptor: async () => (await ready).descriptor(),
      openSession: async input => (await ready).openSession(input),
      recoverSession: async (snapshot, options) => (await ready).recoverSession!(snapshot, options),
    };
  };
}

async function inspectRoot(directory: string, marker: string) {
  const files = (await readdir(directory, { recursive: true, withFileTypes: true })).filter(file => file.isFile());
  expect(files.length).toBeGreaterThan(0);
  let found = false;
  for (const file of files) {
    const bytes = await readFile(join(file.parentPath, file.name));
    if (bytes.includes(marker)) found = true;
  }
  return { found, count: files.length };
}

async function turns(root: string) {
  const log = await readFile(join(root, "requests.jsonl"), "utf8");
  return log.trim().split("\n").flatMap(raw => {
    const request = JSON.parse(raw);
    return request.method === "turn/start" ? [{ raw, threadId: request.params.threadId as string }] : [];
  });
}

describe("Board and external requester history at native dispatch", () => {
  const fixture = nativeRestartFixture();
  for (const delivery of ["direct", "deferred"]) it.each(["Board to Board", "Board to requester", "requester to Board"])(
    `${delivery}: %s`, async order => {
    const { companyId, agentId, temporary, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
    const board = randomUUID(), requester = randomUUID();
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: dispatchToLocalRunner(db, runtimeRoot) });
    for (const id of [board, requester]) {
      await db.insert(authUsers).values({ id, name: "Member", email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id,
        membershipRole: id === board ? "owner" : "member", status: "active" });
    }
    await db.update(companies).set({ defaultResponsibleUserId: board }).where(eq(companies.id, companyId));
    const cwd = join(runtimeRoot, "work");
    await mkdir(cwd, { recursive: true });
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex", model: "test-model", cwd, lifecycleMode: "per_turn" } }).where(eq(agents.id, agentId));
    const issueId = randomUUID();
    const first = order.startsWith("Board") ? board : requester;
    const second = order.endsWith("Board") ? board : requester;
    await db.insert(issues).values({ id: issueId, companyId, title: "Test history", status: "in_progress", workMode: "standard",
      responsibleUserId: first, assigneeAgentId: agentId,
      workspaceSelection: { version: 1, source: "explicit", selection: { kind: "task_directory" } } });
    async function connect() {
      const [app] = await db.insert(toolApplications).values({ companyId, name: `Slack ${issueId}`, type: "chat" }).returning();
      const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: app.id,
        name: `Slack ${issueId}`, uid: randomUUID(), transport: "chat_sdk", connectionPurpose: "channel" }).returning();
      const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection.id, provider: "slack",
        providerAccountId: randomUUID(), publicId: randomUUID(), assignedAgentId: agentId, status: "active" }).returning();
      const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider: "slack", providerAccountId: endpoint.providerAccountId!,
        externalId: randomUUID(), kind: "user" }).returning();
      await db.insert(chatIdentityLinks).values({ companyId, endpointId: endpoint.id, principalId: principal.id,
        paperclipUserId: requester, status: "linked" });
      await db.insert(chatConversations).values({ companyId, endpointId: endpoint.id, issueId, externalConversationId: randomUUID(),
        externalThreadId: randomUUID(), externalLabel: "#team", state: "active" });
    }
    const post = async (user: string, body: string) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: user, body }).returning();
      return heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: user, payload: { issueId, commentId: comment.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId: comment.id, wakeCommentId: comment.id, source: "issue.comment", wakeReason: "issue_commented" } });
    };
    if (first === requester) await connect();
    const wake = await post(first, "Open the shared task.");
    expect(wake).not.toBeNull();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake!.id));
    expect(run.status, run.error ?? "first run").toBe("succeeded");
    const before = join(runtimeRoot, run.nativeSessionId!);
    const start = await turns(before);
    expect(start.length).toBe(1);
    const [opening] = start;
    expect(opening.raw.includes("Open the shared task.")).toBe(true);
    expect(opening.threadId).toMatch(/^[0-9a-f-]{36}$/);
    expect(run.responsibleUserId).toBe(first);
    const privateMarker = `${first === board ? "board" : "requester"}-private-${randomUUID()}`;
    // Seed private provider history, never a task comment or a shared hand-off.
    await writeFile(join(before, "private-history.jsonl"), JSON.stringify({ text: privateMarker }));
    expect((await inspectRoot(before, privateMarker)).found).toBe(true);
    const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.taskKey, issueId)));
    expect(pointer?.sessionParamsJson?.sessionId).toBe(run.nativeSessionId);
    if (second === requester) await connect();
    const sourceRunId = randomUUID();
    await db.update(issues).set({ status: "todo", executionRunId: null, checkoutRunId: null, responsibleUserId: second }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: "failed", errorCode: "adapter_failed", error: "The previous run's session on this sandbox could not be retired (unconfirmed).",
      nativePhase: "terminal_failure", sessionIdBefore: run.sessionIdAfter, contextSnapshot: { issueId }, finishedAt: new Date(),
      ...(delivery === "direct" ? { processPid: 999999999 } : {}) });
    await db.insert(nativeRunFinalizations).values({ runId: sourceRunId, companyId, issueId, phase: "terminal_failure",
      failureCode: "native_continuation_requires_reconciliation", attempt: 3 });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", status: "active", ownerType: "system", returnOwnerAgentId: agentId,
      fingerprint: `native-continuation:${sourceRunId}`, nextAction: "Wait for recovery.", evidence: { runId: sourceRunId } });
    const current = `${second === board ? "board" : "requester"}-message-${randomUUID()}`;
    const posted = await post(second, current);
    if (delivery === "deferred") {
      expect(posted).toBeNull();
      const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
      expect(saved?.requestedByActorId).toBe(second);
      expect(await ensureFreshContinuation(db, { companyId, runId: sourceRunId, trigger: "held_recovery" }))
        .toMatchObject({ kind: "continued", delivery: "saved_input" });
    } else expect(posted?.contextSnapshot?.explicitUserContinuation).toMatchObject({ previousRunId: sourceRunId });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const successors = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${sourceRunId}`));
    expect(successors.length).toBe(1);
    const [next] = successors;
    expect(next.status, next.error ?? "next run").toBe("succeeded");
    expect(next.responsibleUserId).toBe(second);
    if (delivery === "deferred") expect(next.contextSnapshot?.savedInputFreshContinuation).toMatchObject({ sourceRunId });
    const after = join(runtimeRoot, next.nativeSessionId!);
    const requests = await turns(after);
    const latest = requests.at(-1)!;
    const own = first === second;
    // Inspect the whole provider RPC (not just its text field) and every regular file, including
    // the provider's raw request journal. Never print message bodies or contents of the roots.
    const oldRoot = await inspectRoot(before, current);
    const newRoot = await inspectRoot(after, privateMarker);
    const previousInNewRequest = latest.raw.includes(privateMarker);
    const newInPreviousRequest = opening.raw.includes(current);
    console.info("history-isolation", JSON.stringify({ delivery, order, firstRun: run.id, nextRun: next.id,
      firstThread: opening.threadId, nextThread: latest.threadId, previousInNewRequest, newInPreviousRequest,
      previousInNewRoot: newRoot, newInPreviousRoot: oldRoot }));
    expect(latest.threadId).toMatch(/^[0-9a-f-]{36}$/);
    expect(requests.filter(turn => turn.raw.includes(current)).length).toBe(1);
    expect(previousInNewRequest || newInPreviousRequest).toBe(false);
    expect(newRoot.found).toBe(own);
    expect(oldRoot.found).toBe(own);
    expect(latest.threadId === opening.threadId).toBe(own);
    expect(requests.length).toBe(own ? 2 : 1);
    expect(next.nativeSessionId === run.nativeSessionId).toBe(own);
    expect(next.contextSnapshot?.forceFreshSession === true).toBe(!own);
  }, 60_000);
});
