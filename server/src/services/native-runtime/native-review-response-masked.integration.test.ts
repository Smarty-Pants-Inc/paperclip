import { randomUUID } from "node:crypto";
import { eq, inArray } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, authUsers, chatConversations, chatDeliveries, chatEndpointResources, chatEndpoints, chatExternalPrincipals,
  chatIdentityLinks, chatMessageLinks, chatPublications, companies, companyMemberships, completionContracts, createDb,
  heartbeatRuns, issueComments, issueThreadInteractions, issues, nativeRunFinalizations, nativeRunResults, toolApplications,
  toolConnections,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { PrpStructuredRunResult, PrpTerminalState } from "../../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { redactNativeReplyText, redactNativeResultText } from "../../redaction.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { nativeSha256 } from "./canonical.js";
import { CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON } from "../heartbeat-run-summary.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse, recoverCommittedNativeReviewResponse,
  repairCommittedNativeReviewResponse } from "./native-run-finalizer.js";

const support = await getEmbeddedPostgresTestSupport();
const REGISTERED = "synthetic-registered-tool-value-7c2a";
const suite = support.supported ? describe : describe.skip;

// A governed review response posts the agent's whole summary, masked. The run keeps a copy bounded to the protocol's
// 12,000-character summary; the response must not be cut from it. Fixture: the external-chat wait suite's
// governed-review setup (a chat turn waiting behind an earlier completion review), reduced to this case.
suite("governed review response from a masked native result", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-review-response-masked-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  async function seedWaitTurn(summary: string, continuationKind: "response_wake" | "same_agent" = "response_wake") {
    // A value registered by a tool for this run: the port redacts it where it accepts the result, and the run's
    // registry lets every serve-side read redact it too.
    const provider = "telegram" as const;
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const sessionId = randomUUID();
    const runnerInstanceId = randomUUID();
    const contractId = randomUUID();
    const endpointId = randomUUID();
    const resourceId = randomUUID();
    const conversationId = randomUUID();
    const principalId = randomUUID();
    const commentId = randomUUID();
    const deliveryId = randomUUID();
    const userId = `wait-user-${randomUUID()}`;
    const applicationId = randomUUID();
    const connectionId = randomUUID();
    const contractSha256 = `external-chat-wait-${randomUUID()}`;
    // Keep prefix uniqueness as strong as the company's primary key. A five-
    // digit random prefix can collide within this fixture-heavy suite.
    const issuePrefix = `W${companyId.replaceAll("-", "").toUpperCase()}`;

    await db.insert(companies).values({
      id: companyId,
      name: "External chat wait",
      issuePrefix,
      issueCounter: 1,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Waiting chat agent",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" },
      runtimeConfig: {},
      status: "active",
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      issueNumber: 1,
      identifier: `${issuePrefix}-1`,
      title: "Send the photo and wait",
      status: "in_progress",
      workMode: "standard",
      assigneeAgentId: agentId,
    });
    await db.insert(completionContracts).values({
      id: contractId,
      companyId,
      issueId,
      revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA,
      policyVersion: "phase6-v3",
      risk: "low",
      completionAuthority: "agent_claim_policy",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {
        revision: "masked-review-response",
        objective: "Send the requested photo and wait for the next message",
        criteria: [
          { id: "response", requirement: "Return the requested photo" },
        ],
      },
      canonicalSha256: contractSha256,
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: issueId,
      nativeSessionId: sessionId,
      runnerInstanceId,
      completionContractId: contractId,
      completionContractSha256: contractSha256,
      contextSnapshot: {},
    });
    await db
      .update(issues)
      .set({ executionRunId: runId })
      .where(eq(issues.id, issueId));
    await db.insert(toolApplications).values({
      id: applicationId,
      companyId,
      applicationKey: `chat:telegram:${endpointId}`,
      name: "Telegram wait",
      type: "chat",
      status: "active",
    });
    await db.insert(toolConnections).values({
      id: connectionId,
      companyId,
      applicationId,
      name: "Telegram wait",
      uid: `chat-telegram-${endpointId}`,
      connectionPurpose: "channel",
      transport: "chat_sdk",
      status: "active",
      enabled: true,
    });
    await db.insert(chatEndpoints).values({
      id: endpointId,
      companyId,
      connectionId,
      provider,
      publicId: randomUUID(),
      assignedAgentId: agentId,
      status: "active",
      providerAccountId: "telegram-bot",
      allowDirectMessages: true,
      allowUnlinkedPeople: false,
    });
    await db.insert(chatEndpointResources).values({
      id: resourceId,
      companyId,
      endpointId,
      type: "direct_message",
      providerResourceId: "telegram-user",
      label: "Telegram direct message",
      availability: "available",
      enabled: true,
    });
    await db.insert(chatConversations).values({
      id: conversationId,
      companyId,
      endpointId,
      resourceId,
      issueId,
      externalConversationId: "telegram-user",
      externalThreadId: "telegram:telegram-user",
      sessionGeneration: 1,
      externalLabel: "Telegram direct message",
      isDirectMessage: true,
      state: "active",
    });
    await db.insert(chatExternalPrincipals).values({
      id: principalId,
      companyId,
      provider,
      providerAccountId: "telegram-bot",
      externalId: "telegram-user",
      kind: "user",
    });
    await db.insert(chatIdentityLinks).values({
      companyId,
      endpointId,
      principalId,
      paperclipUserId: userId,
      status: "linked",
    });
    await db.insert(authUsers).values({ id: userId, name: "Review owner", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "member",
    });
    await db.insert(issueComments).values({
      id: commentId,
      companyId,
      issueId,
      authorType: "user",
      authorUserId: userId,
      body: "Send the photo, keep this task in progress, and wait.",
    });
    await db.insert(chatDeliveries).values({
      id: deliveryId,
      companyId,
      endpointId,
      conversationId,
      principalId,
      providerEventId: "telegram-wait-message",
      deduplicationKey: "telegram-wait-message",
      eventKind: "message",
      normalizedEvent: {},
      state: "processed",
      attempts: 1,
      processedAt: new Date(),
    });
    await db.insert(chatMessageLinks).values({
      companyId,
      endpointId,
      conversationId,
      deliveryId,
      commentId,
      providerMessageId: "telegram-user:1",
      direction: "inbound",
    });
    await db
      .update(heartbeatRuns)
      .set({
        contextSnapshot: {
          source: `chat:${provider}`,
          paperclipHarnessCheckedOut: true,
          issueId,
          wakeCommentId: commentId,
          wakeCommentIds: [commentId],
          paperclipWake: {
            reason: "External chat message received",
            externalChatProvider: provider,
            checkedOutByHarness: true,
            issue: { id: issueId, workMode: "standard" },
            commentIds: [commentId],
          },
        },
      })
      .where(eq(heartbeatRuns.id, runId));

    const port = new PaperclipControlPlanePort(db, {
      companyId,
      issueId,
      runId,
      agentId,
      sessionId,
      completionContractId: contractId,
      completionContractSha256: contractSha256,
      sourceInstanceId: runnerInstanceId,
      controlPlaneSourceInstanceId: `wait-control-${runId}`,
    }, { secrets: [REGISTERED] });
    await createRunSecretRedactionRegistry(db).register(companyId, runId, REGISTERED);
    await port.openRun({
      identity: { companyId, issueId, runId, agentId, sessionId },
      backendKind: "mock",
      sourceInstanceId: runnerInstanceId,
    });
    const result: PrpStructuredRunResult = {
      ...structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT),
      reportedWorkDisposition: "yielded",
      summary,
      completionClaim: {
        contractRevision: "masked-review-response",
        objectiveSatisfied: true,
        criteria: [
          {
            criterionId: "response",
            status: "satisfied",
            evidenceRefs: [],
          },
        ],
        remainingWork: [],
      },
      evidence: [],
      verification: [],
      attentionRequests: [],
      artifacts: [],
      continuation: {
        kind: continuationKind,
        summary: "Wait for the next authorized Telegram message.",
        idempotencyKey: `telegram-response-wait:${conversationId}`,
      },
    };
    const terminal: PrpTerminalState = {
      ...CONTROL_PLANE_CONFORMANCE_TERMINAL,
      turnTerminalState: "completed",
      runTerminalState: "succeeded",
      reportedWorkDisposition: result.reportedWorkDisposition,
      workAssessmentId: randomUUID(),
      statusDecisionId: randomUUID(),
    };
    await port.completeRun({
      result,
      terminal,
      callerResultId: `wait-result-${runId}`,
    });
    await db
      .update(heartbeatRuns)
      .set({
        status: "running",
        // The executor's run copy: masked, its summary bounded to the protocol limit.
        resultJson: {
          nativeResult: redactNativeResultText(result) as unknown as Record<string, unknown>,
        },
        updatedAt: new Date(),
      })
      .where(eq(heartbeatRuns.id, runId));

    return {
      port, result, terminal,
      agentId,
      companyId,
      conversationId,
      endpointId,
      deliveryId,
      issueId,
      resourceId,
      runId,
      userId,
      commentId,
      principalId,
      storeBinding: { companyId, issueId, runId, agentId, normalizedSessionId: sessionId,
        runnerSourceInstanceId: runnerInstanceId, completionContractId: contractId,
        completionContractSha256: contractSha256, completionContractRevision: "masked-review-response",
        completionContractCriterionIds: ["response"] },
    };
  }


  async function seedPriorCompletionReview(
    fixture: Awaited<ReturnType<typeof seedWaitTurn>>,
  ) {
    const [current] = await db
      .select()
      .from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, fixture.runId));
    const [accepted] = await db
      .select()
      .from(nativeRunResults)
      .where(eq(nativeRunResults.runId, fixture.runId));
    const runId = randomUUID();
    const sessionId = randomUUID();
    const runnerInstanceId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: fixture.issueId,
      nativeSessionId: sessionId,
      runnerInstanceId,
      completionContractId: current!.completionContractId,
      completionContractSha256: current!.completionContractSha256,
      contextSnapshot: {},
      createdAt: new Date(Date.now() - 60_000),
    });
    await db
      .update(issues)
      .set({ executionRunId: runId })
      .where(eq(issues.id, fixture.issueId));
    const port = new PaperclipControlPlanePort(db, {
      companyId: fixture.companyId,
      issueId: fixture.issueId,
      agentId: fixture.agentId,
      runId,
      sessionId,
      completionContractId: current!.completionContractId!,
      completionContractSha256: current!.completionContractSha256!,
      sourceInstanceId: runnerInstanceId,
      controlPlaneSourceInstanceId: `review-control-${runId}`,
    });
    await port.openRun({
      identity: {
        companyId: fixture.companyId,
        issueId: fixture.issueId,
        agentId: fixture.agentId,
        runId,
        sessionId,
      },
      backendKind: "mock",
      sourceInstanceId: runnerInstanceId,
    });
    const result = {
      ...(accepted!.resultJson.result as PrpStructuredRunResult),
      reportedWorkDisposition: "needs_review" as const,
    };
    delete result.continuation;
    result.attentionRequests = [{ kind: "review", ownerClass: "human", summary: "Approve the prepared response before continuing." }];
    const terminal = {
      ...(accepted!.resultJson.terminal as PrpTerminalState),
      reportedWorkDisposition: "needs_review" as const,
    };
    await port.completeRun({
      result,
      terminal,
      callerResultId: `prior-review-${runId}`,
    });
    await finalizeNativeRun({
      db,
      runId,
      workspaceFinalizeStatus: "succeeded",
      projectRunStatus: true,
    });
    const [gate] = await db
      .select()
      .from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.sourceRunId, runId));
    expect(gate).toMatchObject({
      kind: "request_confirmation",
      status: "pending",
      createdByAgentId: fixture.agentId,
      createdByUserId: null,
    });
    await db
      .update(issues)
      .set({ executionRunId: fixture.runId })
      .where(eq(issues.id, fixture.issueId));
    await db
      .update(heartbeatRuns)
      .set({ startedAt: new Date(gate!.createdAt.getTime() + 1) })
      .where(eq(heartbeatRuns.id, fixture.runId));
    return gate!;
  }


  it("posts the whole masked summary once, while the run's copy stays within the protocol limit", async () => {
    const ending = "Do not ship.";
    // Six short assignments grow by 12 characters each once masked; the registered value shrinks by 22 when the port
    // accepts the result. The accepted summary then exceeds the protocol's 12,000 characters only once masked, so a
    // reply cut to that limit would lose its last sentence.
    const assignments = [1, 2, 3, 4, 5, 6].map(n => `TOKEN=a${n}`).join(" ");
    const summary = `Set ${assignments} and ${REGISTERED} before sending. ${"Prepared the photo. ".repeat(700)}`
      .slice(0, 12_000 - ending.length - 1) + ` ${ending}`;
    expect(summary.length).toBe(12_000);
    const maskedAccepted = redactNativeReplyText(summary.split(REGISTERED).join("***REDACTED***"));
    expect(maskedAccepted.length).toBeGreaterThan(12_000 + 20);
    const fixture = await seedWaitTurn(summary);
    await seedPriorCompletionReview(fixture);
    await finalizeNativeRun({ db, runId: fixture.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, fixture.runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, fixture.runId));
    expect(coordinator!.phase).toBe("committed");
    const input = { companyId: fixture.companyId, issueId: fixture.issueId, runId: fixture.runId,
      decisionId: coordinator!.decisionId!, resultId: coordinator!.resultId!, assessmentId: coordinator!.assessmentId!, onlyWhenDue: true };
    expect(await Promise.all([recoverCommittedNativeReviewResponse(db, input), recoverCommittedNativeReviewResponse(db, input)]))
      .toEqual(expect.arrayContaining([true, false]));

    const comments = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, fixture.runId));
    expect(comments).toHaveLength(1);
    // The task's open page hears of the reply once, from an entry that holds none of its text.
    const announced = await db.select().from(activityLog).where(eq(activityLog.runId, fixture.runId));
    expect(announced.filter(entry => entry.action === "issue.comment_added").map(entry => entry.details)).toEqual([
      { commentId: comments[0]!.id, authorizationReason: "allow_chat_run_presentation",
        source: "run_presentation_resolver", presentationSource: "semantic_result_summary" },
    ]);
    const reviewPublications = await db.select().from(chatPublications).where(eq(chatPublications.commentId, comments[0]!.id));
    expect(reviewPublications).toHaveLength(1);
    // What the chat receives: no copy of either secret, and the summary's end.
    const reviewText = String((reviewPublications[0]!.payload as { text?: unknown }).text);
    expect(reviewText.split(REGISTERED)).toHaveLength(1);
    expect(reviewText).not.toMatch(/TOKEN=a\d/);
    expect(reviewText.endsWith(ending)).toBe(true);
    // The reply is the whole masked summary: nothing left out.
    expect(comments[0]!.body.length).toBe(maskedAccepted.length);
    expect(comments[0]!.body).not.toContain("[content omitted]");
    expect(comments[0]!.body.endsWith(ending)).toBe(true);
    expect(comments[0]!.body).not.toMatch(/TOKEN=a\d/);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
    const stored = String((run!.resultJson as { nativeResult?: { summary?: string } }).nativeResult?.summary);
    expect(Array.from(stored).length).toBeLessThanOrEqual(12_000);
    expect(stored).not.toMatch(/TOKEN=a\d/);
    // The run's copy is bounded: it keeps its end and marks what it left out of the middle.
    expect(stored).toContain("[content omitted]");
    expect(stored.endsWith(ending)).toBe(true);
  }, 120_000);

  it("announces the reply the reconciler's repair saves, once", async () => {
    const fixture = await seedWaitTurn("Prepared the photo. I will wait for your next message.");
    await seedPriorCompletionReview(fixture);
    await finalizeNativeRun({ db, runId: fixture.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, fixture.runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, fixture.runId));
    const input = { companyId: fixture.companyId, issueId: fixture.issueId, runId: fixture.runId,
      decisionId: coordinator!.decisionId!, resultId: coordinator!.resultId!, assessmentId: coordinator!.assessmentId! };
    await repairCommittedNativeReviewResponse(db, input);
    await repairCommittedNativeReviewResponse(db, input);
    const comments = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, fixture.runId));
    expect(comments).toHaveLength(1);
    const announced = await db.select().from(activityLog).where(eq(activityLog.runId, fixture.runId));
    expect(announced.filter(entry => entry.action === "issue.comment_added").map(entry => entry.details?.commentId))
      .toEqual([comments[0]!.id]);
  }, 120_000);

  // A chat-bound task's continuation summary reaches the chat once. The agent may already have posted a note with
  // the same text: addComment reuses that note and queues its delivery. A note holding a secret as written is not
  // reused, so its text is never delivered unmasked; the masked summary is posted and delivered instead.
  it.each([
    ["the same text", "Prepared the photo and checked the album. I will continue in a fresh session."],
    ["a secret as written", `Prepared the photo with TOKEN=ab and ${REGISTERED} set. I will continue in a fresh session.`],
  ])("delivers a recovered continuation once when the agent already posted %s", async (_case, summary) => {
    const fixture = await seedWaitTurn(summary, "same_agent");
    // The accepted result as the durable coordinator store keys it (the run's production coordinator path).
    const [accepted] = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, fixture.runId));
    const [bound] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
    const canonicalSha256 = `sha256:${nativeSha256({ result: accepted!.resultJson.result, terminal: accepted!.resultJson.terminal,
      turnId: accepted!.turnId })}`;
    await db.update(nativeRunResults).set({ canonicalSha256, serverFingerprint: `sha256:${nativeSha256({ runId: fixture.runId,
      completionContractSha256: bound!.completionContractSha256, canonicalSha256 })}` }).where(eq(nativeRunResults.id, accepted!.id));
    const [note] = await db.insert(issueComments).values({ companyId: fixture.companyId, issueId: fixture.issueId, authorType: "agent",
      authorAgentId: fixture.agentId, createdByRunId: fixture.runId, body: summary }).returning();
    await finalizeNativeRun({ db, runId: fixture.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, fixture.runId));
    const input = { companyId: fixture.companyId, issueId: fixture.issueId, runId: fixture.runId };
    await recoverCommittedNativeChatResponse(db, input);
    await recoverCommittedNativeChatResponse(db, input);

    const comments = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, fixture.runId));
    const publications = await db.select({ commentId: chatPublications.commentId, payload: chatPublications.payload }).from(chatPublications)
      .where(inArray(chatPublications.commentId, comments.map(comment => comment.id)));
    expect(publications).toHaveLength(1);
    // What the chat receives: no copy of either secret, and the summary's end.
    const deliveredText = String((publications[0]!.payload as { text?: unknown }).text);
    expect(deliveredText.split(REGISTERED)).toHaveLength(1);
    expect(deliveredText.split("TOKEN=ab")).toHaveLength(1);
    expect(deliveredText.endsWith("I will continue in a fresh session.")).toBe(true);
    const delivered = comments.find(comment => comment.id === publications[0]!.commentId)!;
    expect(delivered.body).not.toContain("TOKEN=ab");
    expect(delivered.body.endsWith("I will continue in a fresh session.")).toBe(true);
    // The delivered comment is the note when it says the same text, and a new masked comment when the note holds a
    // secret. It alone carries the chat presentation; a note left beside it does not.
    expect(delivered.id === note!.id).toBe(!summary.includes("TOKEN=ab"));
    expect(delivered.body.split(REGISTERED)).toHaveLength(1);
    expect(delivered.metadata?.authorizationReason).toBe(CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON);
    if (delivered.id !== note!.id) {
      const [left] = await db.select().from(issueComments).where(eq(issueComments.id, note!.id));
      expect(left!.metadata?.authorizationReason).not.toBe(CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON);
    }
  }, 120_000);
});
