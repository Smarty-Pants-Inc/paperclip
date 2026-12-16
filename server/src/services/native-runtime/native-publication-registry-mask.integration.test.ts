import { createHash, randomUUID } from "node:crypto";
import { eq, inArray } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, chatConversations, chatDeliveries, chatEndpointResources, chatEndpoints, chatExternalPrincipals,
  chatIdentityLinks, chatMessageLinks, chatPublications, companies, companyMemberships, completionContracts, createDb,
  heartbeatRuns, issueComments, issues, nativeRunResults, toolApplications, toolConnections,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { PrpStructuredRunResult, PrpTerminalState } from "../../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { redactNativeResultText } from "../../redaction.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { nativeSha256 } from "./canonical.js";
import { CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON } from "../heartbeat-run-summary.js";
import { OUTBOUND_TEXT_WITHHELD, createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { issueService } from "../issues.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";

const support = await getEmbeddedPostgresTestSupport();
const REGISTERED = "synthetic-granted-secret-4f8d";
const SHORT = "k9Qz2"; // under 8 characters
// An environment secret bound to the run: run preparation puts it in the output secret store, not the registry.
const ENV_BOUND = "synthetic-bound-env-secret-91c3";
const suite = support.supported ? describe : describe.skip;
const sha256 = (text: string) => createHash("sha256").update(text).digest("hex");
/** Copies of `value` in `text`, counted by hash: every window of its length whose hash is the value's. */
const copiesByHash = (text: string, value: string) => {
  let copies = 0;
  for (let index = 0; index + value.length <= text.length; index++) {
    if (sha256(text.slice(index, index + value.length)) === sha256(value)) copies++;
  }
  return copies;
};

// Text a run writes is stored as a comment and published to the task's chat. A secret the agent read mid-run (through
// the agent secrets route, which registers it in the run's registry only) must not reach either, whatever its length.
// Fixture: the external-chat wait setup of the masked review response suite, with the values in the registry only.
suite("publication of a run's text, masked by the run's registry", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-publication-registry-mask-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  async function seedWaitTurn(summary: string, continuationKind: "response_wake" | "same_agent" = "response_wake") {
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
        revision: "publication-mask",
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
    });
    // Read mid-run through the agent secrets route: that route registers each value in the run's registry only, so
    // the port, set up before, does not know them and keeps the result as written.
    for (const value of [REGISTERED, SHORT]) await createRunSecretRedactionRegistry(db).register(companyId, runId, value);
    await createRunOutputSecretStore(db).registerAll(companyId, runId, [ENV_BOUND]);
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
        contractRevision: "publication-mask",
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
        completionContractSha256: contractSha256, completionContractRevision: "publication-mask",
        completionContractCriterionIds: ["response"] },
    };
  }



  // The final reply the server posts from the run's accepted result.
  it("posts the final reply and its chat publication with no registered value", async () => {
    const summary = `Uploaded the photo with ${REGISTERED} and pin ${SHORT}. I will continue in a fresh session.`;
    const fixture = await seedWaitTurn(summary, "same_agent");
    // The accepted result as the durable coordinator store keys it (the run's production coordinator path).
    const [accepted] = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, fixture.runId));
    const [bound] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
    const canonicalSha256 = `sha256:${nativeSha256({ result: accepted!.resultJson.result, terminal: accepted!.resultJson.terminal,
      turnId: accepted!.turnId })}`;
    await db.update(nativeRunResults).set({ canonicalSha256, serverFingerprint: `sha256:${nativeSha256({ runId: fixture.runId,
      completionContractSha256: bound!.completionContractSha256, canonicalSha256 })}` }).where(eq(nativeRunResults.id, accepted!.id));
    await finalizeNativeRun({ db, runId: fixture.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, fixture.runId));
    await recoverCommittedNativeChatResponse(db, { companyId: fixture.companyId, issueId: fixture.issueId, runId: fixture.runId });

    const comments = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, fixture.runId));
    const reply = comments.find(comment => comment.metadata?.authorizationReason === CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON);
    expect(reply).toBeDefined();
    const publications = await db.select({ payload: chatPublications.payload }).from(chatPublications)
      .where(eq(chatPublications.commentId, reply!.id));
    expect(publications).toHaveLength(1);
    const published = String((publications[0]!.payload as { text?: unknown }).text);
    for (const value of [REGISTERED, SHORT]) {
      expect(copiesByHash(reply!.body, value)).toBe(0);
      expect(copiesByHash(published, value)).toBe(0);
    }
    expect(published.endsWith("I will continue in a fresh session.")).toBe(true);
  }, 120_000);

  // The agent posted its final answer itself before the run ended. The stored comment is masked and the answer as written
  // is not, so they are compared in one form: the server's reply reuses the agent's comment and posts nothing twice.
  it("posts a final answer the agent already posted once", async () => {
    const summary = `Uploaded the photo with ${REGISTERED}. I will continue in a fresh session.`;
    const fixture = await seedWaitTurn(summary, "same_agent");
    await issueService(db).addComment(fixture.issueId, summary, { agentId: fixture.agentId, runId: fixture.runId },
      { authorizationReason: CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON });
    const [accepted] = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, fixture.runId));
    const [bound] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
    const canonicalSha256 = `sha256:${nativeSha256({ result: accepted!.resultJson.result, terminal: accepted!.resultJson.terminal,
      turnId: accepted!.turnId })}`;
    await db.update(nativeRunResults).set({ canonicalSha256, serverFingerprint: `sha256:${nativeSha256({ runId: fixture.runId,
      completionContractSha256: bound!.completionContractSha256, canonicalSha256 })}` }).where(eq(nativeRunResults.id, accepted!.id));
    await finalizeNativeRun({ db, runId: fixture.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, fixture.runId));
    await recoverCommittedNativeChatResponse(db, { companyId: fixture.companyId, issueId: fixture.issueId, runId: fixture.runId });
    const comments = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, fixture.runId));
    expect(comments.filter(comment => comment.body.includes("Uploaded the photo"))).toHaveLength(1);
    for (const comment of comments) expect(copiesByHash(comment.body, REGISTERED)).toBe(0);
  }, 120_000);

  // A comment the agent writes itself (report_progress, the API) is stored, and published where its reason allows.
  it("stores and publishes an agent's own comment with no registered value", async () => {
    const fixture = await seedWaitTurn("Uploaded the photo. I will continue in a fresh session.", "same_agent");
    const body = `Progress: signed in with ${REGISTERED}, pin ${SHORT}, key ${ENV_BOUND}.`;
    const comment = await issueService(db).addComment(fixture.issueId, body, { agentId: fixture.agentId, runId: fixture.runId },
      { authorizationReason: CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON });
    const [stored] = await db.select().from(issueComments).where(eq(issueComments.id, comment.id));
    const publications = await db.select({ payload: chatPublications.payload }).from(chatPublications)
      .where(inArray(chatPublications.commentId, [comment.id]));
    expect(publications.length).toBeGreaterThan(0);
    for (const value of [REGISTERED, SHORT, ENV_BOUND]) {
      expect(copiesByHash(stored!.body, value)).toBe(0);
      for (const publication of publications) expect(copiesByHash(JSON.stringify(publication.payload), value)).toBe(0);
    }
    expect(stored!.body).toBe("Progress: signed in with ***REDACTED***, pin ***REDACTED***, key ***REDACTED***.");
  }, 120_000);

  // A value read in one turn and repeated in a later turn of the same task: the later run's registry does not hold
  // it, the task's does.
  it("masks a value registered by an earlier run of the task in a later run's comment", async () => {
    const fixture = await seedWaitTurn("Uploaded the photo. I will continue in a fresh session.", "same_agent");
    const [later] = await db.insert(heartbeatRuns).values({ companyId: fixture.companyId, agentId: fixture.agentId,
      status: "running", runtimeMode: "native", nativeIssueId: fixture.issueId, contextSnapshot: { issueId: fixture.issueId } }).returning();
    const comment = await issueService(db).addComment(fixture.issueId, `Turn two still uses ${REGISTERED}.`,
      { agentId: fixture.agentId, runId: later!.id }, { authorizationReason: CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON });
    const publications = await db.select({ payload: chatPublications.payload }).from(chatPublications)
      .where(eq(chatPublications.commentId, comment.id));
    expect(copiesByHash(comment.body, REGISTERED)).toBe(0);
    for (const publication of publications) expect(copiesByHash(JSON.stringify(publication.payload), REGISTERED)).toBe(0);
    expect(comment.body).toBe("Turn two still uses ***REDACTED***.");
  }, 120_000);

  // A registry that cannot be read withholds the text; the comment (the server's reply) is still posted.
  it("withholds a run's comment whose registry cannot be read, and still posts it", async () => {
    const fixture = await seedWaitTurn("Uploaded the photo. I will continue in a fresh session.", "same_agent");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
    const snapshot = run!.contextSnapshot as Record<string, unknown>;
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...snapshot, paperclipSecretRedactions: [
      ...(snapshot.paperclipSecretRedactions as unknown[]), { fingerprintSha256: "0".repeat(64), material: { scheme: "unreadable" } },
    ] } }).where(eq(heartbeatRuns.id, fixture.runId));
    const comment = await issueService(db).addComment(fixture.issueId, `Progress: signed in with ${REGISTERED}.`,
      { agentId: fixture.agentId, runId: fixture.runId }, { authorizationReason: CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON });
    expect(comment.body).toBe(OUTBOUND_TEXT_WITHHELD);
    const publications = await db.select({ payload: chatPublications.payload }).from(chatPublications)
      .where(eq(chatPublications.commentId, comment.id));
    expect(publications.length).toBeGreaterThan(0);
    for (const publication of publications) expect(String((publication.payload as { text?: unknown }).text)).toBe(OUTBOUND_TEXT_WITHHELD);
  }, 120_000);

  // A person's comment is not a run's text: it is stored as written.
  it("keeps a person's comment as written", async () => {
    const fixture = await seedWaitTurn("Uploaded the photo. I will continue in a fresh session.", "same_agent");
    const body = `Use pin ${SHORT} next time.`;
    const comment = await issueService(db).addComment(fixture.issueId, body, { userId: fixture.userId });
    const [stored] = await db.select().from(issueComments).where(eq(issueComments.id, comment.id));
    expect(stored!.body).toBe(body);
  }, 120_000);
});
