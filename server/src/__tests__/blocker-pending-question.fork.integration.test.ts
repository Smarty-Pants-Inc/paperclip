import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, decisionRetention, decisionTriage, executionWorkspaces,
  chatConversations, chatEndpoints, chatPublications, toolApplications, toolConnections,
  heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations,
  nativeRunResults, principalPermissionGrants, statusDecisions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { accessRoutes } from "../routes/access.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { issueService } from "../services/issues.js";
import { NATIVE_TERMINAL_HOLD_CAUSE } from "../services/native-runtime/native-terminal-hold.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { materializeNativeInteractionResponses } from "../services/native-runtime/native-interaction-bridge.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { adoptSystemRecovery, updateSystemRecovery } from "../services/system-recovery.js";
import { readSystemRecovery } from "../services/system-recovery-state.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a blocked task waiting for a person's answer", () => {
  const h = createAttentionServiceHarness();

  async function commitQuestionWait(companyId: string, issueId: string, runId: string, userId: string, questionId: string) {
    const { db } = h;
    // A later instruction puts the question in history while the agent records what it is waiting for.
    // Removing that comment makes the unanswered question current again.
    const [note] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "I will answer shortly.", createdAt: new Date(Date.now() + 1_000) }).returning();
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId, responsibleUserId: userId }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: randomUUID(), canonicalSha256: randomUUID(), schemaStatus: "accepted", resultJson: {
        result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "blocked", summary: "Waiting for the report choice.",
          completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [],
            remainingWork: [{ description: "Write the report", blocksCompletion: true }] },
          blocker: { owner: { kind: "external", name: "Editor" }, scope: "current_track", reasonCode: "other", unblockAction: "Choose a report" },
          evidence: [], verification: [], attentionRequests: [], artifacts: [] },
        terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "blocked" },
      } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", resultId });
    expect(await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true })).toMatchObject({ phase: "committed" });
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    expect(decision).toMatchObject({ applicationState: "applied", toStatus: "blocked", decisionJson: { awaitingInteractionIds: [questionId] } });
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, note!.id));
  }

  async function setup(question: boolean, phase: "adopted" | "unbound" | "bound" | "held",
    policy: "wake_assignee" | "wake_assignee_on_accept" = "wake_assignee", separateRecipient = false,
    origin?: "opening" | "reference" | "Slack publication" | "chat source") {
    const { db } = h;
    const { companyId, workerId, reviewerId, errorAgentId } = await h.seedCompany();
    const userId = randomUUID();
    await db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, errorAgentId));
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    const recipient = separateRecipient ? randomUUID() : userId;
    let memberId: string | undefined;
    if (separateRecipient) {
      await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: userId,
        permissionKey: "users:manage_permissions" });
      await db.insert(authUsers).values({ id: recipient, name: "Respondent", email: `${recipient}@example.invalid`,
        createdAt: new Date(), updatedAt: new Date() });
      const [member] = await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: recipient,
        status: "active", membershipRole: "member" }).returning();
      memberId = member!.id;
    }
    await db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    const issueId = await h.insertIssue({ companyId, identifier: "ATN-1", title: "Choose a report",
      status: "in_progress", assigneeAgentId: workerId, responsibleUserId: userId });
    if (origin === "Slack publication") {
      const [app] = await db.insert(toolApplications).values({ companyId, name: "Slack", type: "chat" }).returning();
      const connectionId = randomUUID(), endpointId = randomUUID();
      await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId: app!.id, uid: connectionId,
        name: "Slack", transport: "chat_sdk", connectionPurpose: "channel" });
      await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "slack", publicId: endpointId,
        assignedAgentId: workerId, status: "active", publicationMode: "automatic" });
      await db.insert(chatConversations).values({ companyId, endpointId, issueId, externalConversationId: "channel",
        externalThreadId: issueId, externalLabel: "#reports", state: "active" });
    }
    const comment = origin ? await issueService(db).addComment(issueId, "Prepare a report.", { userId }) : null;
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: workerId, issueId, scopeKind: "issue",
      runtimeMode: "native", nativeIssueId: issueId, status: "running", startedAt: new Date(), contextSnapshot: { issueId,
        ...(comment && origin !== "reference" && { taskId: issueId, source: origin === "chat source" ? "chat:slack" : "issue.comment", wakeReason: "issue_commented",
          commentId: comment.id, wakeCommentId: comment.id, wakeCommentIds: [comment.id] }) } }).returning();
    const runId = run!.id;
    const ask = question ? await issueThreadInteractionService(db).create({ companyId, id: issueId }, {
      kind: "ask_user_questions", sourceRunId: runId, continuationPolicy: policy, addresseeUserId: recipient,
      ...(origin === "reference" && { sourceCommentId: comment!.id }),
      payload: { version: 1, questions: [{ id: "scope", prompt: "Which report?", selectionMode: "single",
        options: [{ id: "current", label: "Current" }, { id: "all", label: "All" }] }] },
    }, { agentId: workerId, runId }) : null;
    if (question) expect(ask).toMatchObject({ status: "pending", continuationPolicy: policy });
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    if (phase === "bound" || phase === "held") await commitQuestionWait(companyId, issueId, runId, userId, ask!.id);
    else await db.update(heartbeatRuns).set({ status: "failed", nativePhase: "terminal_failure",
      errorCode: "native_session_interrupted", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    if (phase === "adopted" || phase === "held") {
      const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
        kind: "active_run_watchdog", cause: NATIVE_TERMINAL_HOLD_CAUSE, ownerType: "system",
        fingerprint: `native-terminal:${runId}`, nextAction: "Recover workspace", evidence: { runId } }).returning();
      await adoptSystemRecovery(db, { companyId, issueId, runId, actionId: hold!.id });
      const [current] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
      expect(current).toMatchObject({ status: "active", evidence: { systemRecovery: { sourceRunId: runId } } });
    }
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: "true" } }).where(eq(agents.id, workerId));
    function board(viewer: string) {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId: viewer, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: viewer === userId ? "owner" : "member", status: "active" }] };
        next();
      });
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))), attentionRoutes(db),
        accessRoutes(db, { deploymentMode: "authenticated", deploymentExposure: "private", bindHost: "127.0.0.1", allowedHostnames: [] }));
      app.use(errorHandler);
      return app;
    }
    return { app: board(userId), api: `/api/companies/${companyId}`, companyId, issueId, ask, userId, reviewerId, workerId,
      recipient, memberId, board, runId, comment };
  }

  it.each(["wake_assignee", "wake_assignee_on_accept"] as const)("shows only a question that starts the assignee once: %s", async policy => {
    const { app, api, companyId, issueId, ask, userId, workerId } = await setup(true, "bound", policy);
    // A new instruction on another task must not make this question historical.
    const other = await h.insertIssue({ companyId, identifier: "ATN-2", title: "Other", status: "todo" });
    await h.db.insert(issueComments).values({ companyId, issueId: other, authorType: "user", authorUserId: userId,
      body: "Proceed.", createdAt: new Date(new Date(ask!.createdAt).getTime() + 1_000) });
    const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
    expect.soft(mine.items.map((item: { sourceKind: string }) => item.sourceKind)).toEqual(["issue_thread_interaction"]);
    expect(mine.items).toContainEqual(expect.objectContaining({ subject: expect.objectContaining({ id: ask!.id }) }));
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
    const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
    expect.soft(detail.blockerAttention.state).toBe("covered");
    expect.soft(summary.blockerAttention.state).toBe("covered");
    expect(summary).not.toHaveProperty("hasPendingPersonQuestion");
    await answer(app, issueId, ask!.id);
    const runs = await h.db.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'interactionId' = ${ask!.id}`));
    expect(runs).toEqual([{ status: "succeeded", agentId: workerId }]);
  });

  async function answer(app: ReturnType<typeof express>, issueId: string, questionId: string) {
    const result = await request(app).post(`/api/issues/${issueId}/interactions/${questionId}/respond`)
      .send({ answers: [{ questionId: "scope", optionIds: ["current"] }] }).expect(200);
    expect(result.body.status).toBe("answered");
    await heartbeatService(h.db).drainActiveRunExecutions();
  }

  it.each(["adopted", "unbound", "held", "held on accept", "wrong source", "held after comment", "held after comment on accept",
    "edited opening", "unread reference", "Slack publication", "chat source"] as const)("only a block waiting for this answer can resume: %s", async phase => {
    const fromComment = phase === "held after comment" || phase === "held after comment on accept";
    const held = phase === "held" || phase === "held on accept" || fromComment;
    const external = phase === "Slack publication" || phase === "chat source";
    const separateRecipient = held || external || phase === "edited opening" || phase === "unread reference";
    const origin = external ? phase : phase === "unread reference" ? "reference" : fromComment || phase === "edited opening" ? "opening" : undefined;
    const { app, api, companyId, issueId, ask, runId, workerId, recipient, board, comment } = await setup(true,
      phase === "adopted" || phase === "unbound" ? phase : "held",
      phase.endsWith("on accept") ? "wake_assignee_on_accept" : "wake_assignee", separateRecipient, origin);
    if (external) {
      const published = await h.db.select({ id: chatPublications.id }).from(chatPublications).where(and(
        eq(chatPublications.companyId, companyId), eq(chatPublications.issueId, issueId),
        sql`${chatPublications.payload}->>'interactionId' = ${ask!.id}`));
      expect(published).toHaveLength(phase === "Slack publication" ? 1 : 0);
    }
    if (phase === "edited opening") {
      await h.db.update(issueComments).set({ body: "Prepare the revised report.", updatedAt: new Date() })
        .where(eq(issueComments.id, comment!.id));
    }
    if (phase === "wrong source") {
      const other = await h.insertIssue({ companyId, identifier: "ATN-2", title: "Other", status: "done" });
      const [source] = await h.db.insert(heartbeatRuns).values({ companyId, agentId: workerId, issueId: other,
        status: "failed", finishedAt: new Date() }).returning();
      await h.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{runId}', to_jsonb(${source!.id}::text))` })
        .where(eq(issueRecoveryActions.sourceIssueId, issueId));
    }
    const mine = `${api}/attention?view=mine&all=true`;
    const respondent = board(recipient);
    const items = (await request(respondent).get(mine).expect(200)).body;
    expect.soft(items.countsBySourceKind).toMatchObject({ issue_thread_interaction: 1, blocker_attention: separateRecipient ? 0 : 1 });
    if (separateRecipient) expect.soft((await request(app).get(mine).expect(200)).body.items)
      .toMatchObject(held ? [] : [{ sourceKind: "blocker_attention", subject: { id: issueId } }]);
    expect.soft((await request(app).get(`/api/issues/${issueId}`).expect(200)).body.blockerAttention.state)
      .toBe(held ? "covered" : "needs_attention");
    await answer(respondent, issueId, ask!.id);
    const receipt = () => h.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `question-response:${ask!.id}`))).then(rows => rows[0]);
    if (phase === "unbound") {
      expect(await receipt()).toMatchObject({ status: "skipped" });
      return;
    }
    expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    if (external) expect(await receipt()).toMatchObject({ payload: { externalChatContinuation: true } });
    if (comment) {
      expect(ask!.sourceCommentId).toBe(phase === "unread reference" ? comment.id : null);
      expect(comment.authorUserId).not.toBe(recipient);
      expect(await receipt()).toMatchObject({ requestedByActorId: recipient,
        payload: { interactionId: ask!.id, sourceCommentId: comment.id, sourceRunId: runId,
          _paperclipWakeContext: { wakeCommentIds: [comment.id] } } });
    }
    const [hold] = await h.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const state = readSystemRecovery(hold!.evidence)!;
    const actionId = hold!.id;
    expect(await updateSystemRecovery(h.db, { companyId, issueId, actionId, runId }, state,
      { ...state, revision: state.revision + 1, state: "complete", phase: "reconcile_effects", attempts: 1 })).toBe(true);
    expect(await issueRecoveryActionService(h.db).resolveActiveForIssue({ companyId, sourceIssueId: issueId, actionId,
      status: "resolved", outcome: "restored" })).toMatchObject({ status: "resolved" });
    const heartbeat = heartbeatService(h.db);
    const requestId = (await receipt())!.id;
    const resume = () => heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId, onError: error => { throw error; } });
    if (comment) {
      // Count all successors before the local process runs and can request disposition repair.
      closeProcessRunAdmission();
      try {
        await resume();
        await resume();
        const queued = await h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
          eq(heartbeatRuns.issueId, issueId), ne(heartbeatRuns.id, runId)));
        expect(queued).toMatchObject(held ? [{ status: "queued", agentId: workerId, wakeupRequestId: requestId }] : []);
        if (held) expect(await materializeNativeInteractionResponses({ db: h.db, companyId, issueId,
          runId: queued[0]!.id, agentId: workerId, interactionIds: [ask!.id] })).toMatchObject([{ interactionId: ask!.id,
          response: { status: "answered", result: { answers: [{ questionId: "scope", optionIds: ["current"] }] } } }]);
      } finally { resetProcessRunAdmissionForTests(); }
      await heartbeat.resumeQueuedRunsForAgent(companyId, workerId);
    } else await resume();
    await heartbeat.drainActiveRunExecutions();
    await resume();
    const runs = await h.db.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId,
      context: heartbeatRuns.contextSnapshot, wake: heartbeatRuns.wakeupRequestId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId),
        sql`${heartbeatRuns.contextSnapshot}->>'interactionId' = ${ask!.id}`));
    if (held) {
      expect(runs).toMatchObject([{ status: "succeeded", agentId: workerId, wake: requestId,
        context: { interactionId: ask!.id, interactionStatus: "answered" } }]);
      if (comment) {
        expect(runs[0]!.context?.sourceCommentId).toBe(comment.id);
        expect(runs[0]!.context?.wakeCommentId).toBeUndefined();
        expect(runs[0]!.context?.wakeCommentIds).toBeUndefined();
        expect((await receipt())!.payload?.wakeCommentIds).toBeUndefined();
      }
      for (const viewer of [app, respondent]) {
        const after = (await request(viewer).get(mine).expect(200)).body;
        expect(after.countsBySourceKind).toMatchObject({ issue_thread_interaction: 0, blocker_attention: 0 });
      }
    } else {
      expect(runs).toEqual([]);
      expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
      expect((await request(app).get(mine).expect(200)).body.countsBySourceKind.blocker_attention).toBe(1);
    }
  });

  it.each(["answered", "dismissed", "historical", "non-waking", "agent-addressed", "no respondent", "unassigned", "cancelled dependency"])(
    "does not hide a blocker for a separate or inactive question: %s", async scenario => {
      const { app, api, companyId, issueId, ask, userId, reviewerId } = await setup(true, "bound");
      const { db } = h;
      let blockerId = issueId;
      if (scenario === "cancelled dependency") {
        blockerId = await h.insertIssue({ companyId, identifier: "ATN-2", title: "Upstream", status: "cancelled" });
        await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: issueId, type: "blocks" });
      } else if (scenario === "historical") {
        await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
          body: "Continue without this answer.", createdAt: new Date(new Date(ask!.createdAt).getTime() + 1_000) });
      } else if (scenario === "unassigned") {
        await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, issueId));
      } else {
        await db.update(issueThreadInteractions).set(scenario === "answered" ? { status: "answered" }
          : scenario === "dismissed" ? { dismissedAt: new Date() }
          : scenario === "non-waking" ? { continuationPolicy: "none" }
          : { addresseeUserId: null, addresseeAgentId: scenario === "no respondent" ? null : reviewerId })
          .where(eq(issueThreadInteractions.id, ask!.id));
      }
      const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
      expect(mine.items.filter((item: { sourceKind: string }) => item.sourceKind === "blocker_attention"))
        .toMatchObject([{ subject: { id: blockerId } }]);
      const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
      const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
      expect(detail.blockerAttention).toMatchObject({ state: "needs_attention", terminalBlockerIssueId: blockerId });
      expect(summary.blockerAttention.state).toBe("needs_attention");
    });

  it.each(["removed", "viewer", "lost access", "archive", "snooze", "company archive", "company snooze"] as const)(
    "restores the owner's request when the only respondent is unavailable: %s", async action => {
    const { app, api, companyId, issueId, recipient, board, memberId, ask, userId } = await setup(true, "held", "wake_assignee", true);
    const respondent = board(recipient);
    const mine = `${api}/attention?view=mine&all=true`;
    const before = (await request(respondent).get(mine).expect(200)).body;
    expect(before.items).toMatchObject([{ sourceKind: "issue_thread_interaction", subject: { id: ask!.id } }]);
    expect.soft((await request(app).get(mine).expect(200)).body.items).toEqual([]);
    expect.soft((await request(app).get(`${api}/attention/summary`).expect(200)).body.deskBadgeCount).toBe(0);
    if (action === "removed") {
      await request(app).post(`${api}/members/${memberId}/archive`).send({}).expect(200);
    } else if (action === "lost access") {
      await h.db.update(issues).set({ visibility: "private" }).where(eq(issues.id, issueId));
      expect((await request(respondent).get(mine).expect(200)).body.items).toEqual([]);
    } else if (action === "viewer") {
      await h.db.update(companyMemberships).set({ membershipRole: "viewer" }).where(eq(companyMemberships.id, memberId!));
    } else if (action === "company archive") {
      await h.db.update(decisionRetention).set({ archivedAt: new Date(), archivedByType: "user", archivedByUserId: userId })
        .where(eq(decisionRetention.sourceId, ask!.id));
    } else if (action === "company snooze") {
      await h.db.insert(decisionTriage).values({ companyId, sourceKind: "issue_thread_interaction", sourceId: ask!.id,
        setByType: "user", setByUserId: userId, snoozedUntil: new Date(Date.now() + 60_000) });
    } else {
      await request(respondent).post(`${api}/attention/issue_thread_interaction/${ask!.id}/close`)
        .send({ mode: action, ...(action === "snooze" ? { until: new Date(Date.now() + 60_000).toISOString() } : {}) }).expect(200);
      expect((await request(respondent).get(mine).expect(200)).body.items).toEqual([]);
    }
    const after = (await request(app).get(mine).expect(200)).body;
    expect.soft(after.items).toMatchObject([{ sourceKind: "blocker_attention", subject: { id: issueId } }]);
    expect(JSON.stringify(after.items)).not.toContain("Which report?");
    const count = (await request(app).get(`${api}/attention/summary`).expect(200)).body;
    for (const read of [after, count]) expect.soft(read).toMatchObject({ totalCount: 1, deskBadgeCount: 1, viewCounts: { mine: 1 },
      countsBySourceKind: { issue_thread_interaction: 0, blocker_attention: 1 } });
    const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
    const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
    expect.soft(detail.blockerAttention.state).toBe("needs_attention");
    expect.soft(summary.blockerAttention.state).toBe("needs_attention");
  });

  it.each(["paused", "terminated", "wake off", "other agent", "changed version", "not awaited", "dashboard", "dependant", "finalized dependency"])(
    "checks the current answer path before covering a task: %s", async scenario => {
      const { app, api, companyId, issueId, workerId, reviewerId, userId } = await setup(true, "bound");
      const { db } = h;
      if (scenario === "dashboard") {
        await db.update(issues).set({ originKind: "responsibility_dashboard", originId: userId, createdByUserId: userId })
          .where(eq(issues.id, issueId));
      } else if (scenario === "other agent") {
        await db.update(issues).set({ assigneeAgentId: reviewerId }).where(eq(issues.id, issueId));
      } else if (scenario === "changed version") {
        await db.update(issues).set({ statusVersion: sql`${issues.statusVersion} + 1` }).where(eq(issues.id, issueId));
      } else if (scenario === "not awaited") {
        await db.update(statusDecisions).set({ decisionJson: sql`${statusDecisions.decisionJson} - 'awaitingInteractionIds'` })
          .where(eq(statusDecisions.issueId, issueId));
      } else if (scenario === "dependant") {
        const downstream = await h.insertIssue({ companyId, identifier: "ATN-2", title: "Needs the report", status: "blocked" });
        await db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: downstream, type: "blocks" });
      } else if (scenario === "finalized dependency") {
        const upstream = await h.insertIssue({ companyId, identifier: "ATN-2", title: "Report input", status: "done" });
        const [ws] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: upstream, mode: "shared_workspace",
          strategyType: "project_primary", name: "Completed" }).returning();
        await db.update(issues).set({ executionWorkspaceId: ws!.id }).where(eq(issues.id, upstream));
        await db.insert(issueRelations).values({ companyId, issueId: upstream, relatedIssueId: issueId, type: "blocks" });
      } else {
        await db.update(agents).set(scenario === "wake off" ? { runtimeConfig: { heartbeat: { wakeOnDemand: false } } }
          : { status: scenario }).where(eq(agents.id, workerId));
      }
      const covered = scenario === "finalized dependency";
      const state = covered ? "covered" : "needs_attention";
      const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
      const blockers = mine.items.filter((item: { sourceKind: string }) => item.sourceKind === "blocker_attention");
      expect.soft(blockers).toMatchObject(covered ? [] : [{ subject: { id: issueId } }]);
      if (scenario === "dependant") expect.soft(blockers[0]?.detail.blockedTaskCount).toBe(1);
      const detail = (await request(app).get(`/api/issues/${issueId}`).expect(200)).body;
      const [summary] = (await request(app).get(`${api}/issues/summaries`).query({ ids: issueId }).expect(200)).body;
      expect.soft(detail.blockerAttention.state).toBe(state);
      expect.soft(summary.blockerAttention.state).toBe(state);
    });

  it.each([true, false])("still asks for help without a question, with an adopted recovery: %s", async adopted => {
    const { app, api, issueId } = await setup(false, adopted ? "adopted" : "unbound");
    const mine = (await request(app).get(`${api}/attention?view=mine&all=true`).expect(200)).body;
    expect(mine.items).toMatchObject([{ sourceKind: "blocker_attention", subject: { id: issueId } }]);
    expect((await request(app).get(`${api}/attention/summary`).expect(200)).body.totalCount).toBe(1);
  });
});
