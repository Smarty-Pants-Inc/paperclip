import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { failRefusedWakeAnswers } from "../question-response-delivery.js";
import { PROVIDER_INPUT_ID_HOLDS_VALUE, providerInputRedactor } from "../provider-input-redaction.js";
import { sendableInteractionResponses } from "../withheld-answers.js";
import { notifyChatRunMilestones } from "../chat-run-milestone-notifications.js";
import { notifyNativeFinalizationWork } from "../native-finalization-notifications.js";
import { accessService } from "../access.js";
import { initializeRunIdentity } from "../run-identity.js";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { createFullDatabaseResponseCapture, installDatabaseResponseCapture } from "../../__tests__/helpers/full-database-response-capture.js";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  approvals,
  chatActions,
  chatConversations,
  chatDeliveries,
  chatEndpointResources,
  chatEndpoints,
  chatExternalPrincipals,
  chatGitHubConfigurations,
  chatGitHubReviews,
  chatIdentityLinks,
  chatMessageLinks,
  chatPublications,
  companies,
  companyMemberships,
  completionContracts,
  environmentLeases,
  closeRegisteredClients,
  createDb,
  subscribeDatabaseWork,
  heartbeatRuns,
  issueComments,
  issueAttachments,
  issueApprovals,
  issueThreadInteractions,
  issueQuestionResponseDeliveries,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  runIdentityContexts,
  statusDecisions,
  toolApplications,
  toolConnections,
  toolOauthStates,
  chatVoiceSessions, chatVoiceReplies, chatVoiceToolCalls,
  workspaceOperations,
} from "@paperclipai/db";
import { validatePrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";
import type {
  PrpStructuredRunResult,
  PrpTerminalState,
} from "../../vendor/paperclip-runner/index.js";

import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { finalizeNativeRun, recoverCommittedNativeReviewResponse } from "./native-run-finalizer.js";
import { commitNativeStatusDecision } from "./status-decision-committer.js";
import { configureAgentLifecycle, createAgentLifecycle, processAgentLifecycle } from "../agent-lifecycle.js";
import { createOAuthStateStore } from "../tool-access/oauth/state.js";
import { approvalRecords } from "../approvals.js";
import { issueApprovalService } from "../issue-approvals.js";
import { NativeRunCoordinatorStore } from "./native-run-coordinator-store.js";
import { nativeReviewResponseWork } from "./native-review-response-work.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { idleWorkSnapshot } from "../task-admission.js";
import { nativeCompletionFeedback } from "./native-completion-feedback.js";
import { hasPublishedGitHubReview, readInheritedGitHubReviewWait } from "../chat-channels/github/review-wait.js";
import * as chatWaitAuthority from "./chat-attachment-reuse.js";
import * as publishedReviewAuthority from "../chat-channels/github/review-wait.js";
import { toolAccessService } from "../tool-access.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import {
  authorizeNativeChatReviewPresentation,
  hasMaterializedNativeReviewResponse,
} from "./native-chat-review-presentation.js";
import * as nativeChatReviewPresentation from "./native-chat-review-presentation.js";
import { resolveChatRunPresentationAuthorizationReason } from "../chat-run-publications.js";
import { resolveHeartbeatRunResponse } from "../heartbeat-run-summary.js";
import { issueService } from "../issues.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { reconcileNativeFinalizations } from "./native-finalization-reconciler.js";
import { recoveryService } from "../recovery/service.js";
import {
  authorizeChatConversationForBoundRun,
  isExternalChatWaitAuthorizationContention,
  resolveExternalChatResponseWaitAuthorization,
} from "./chat-attachment-reuse.js";
import { attestReviewedExternalChatRun, buildPaperclipWakePayload, heartbeatService } from "../heartbeat.js";
import { voiceCredentialFingerprint } from "../voice/voice-session-store.js";
import { nativeSha256 } from "./canonical.js";
import { questionResponseDeliveryValues } from "../question-response-delivery.js";
import { resolveExternalChatQuestionResponse } from "./external-chat-question-response.js";
import { listExternalReviewWaits } from "./external-review-wait.js";
import { materializeExternalChatQuestionResponseInput } from "./external-chat-question-response-input.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { selectHeartbeatRuntime } from "../heartbeat/runtime-selection.js";
import { toEnvironmentLease } from "../environments.js";
import { resolveHeartbeatNativeRuntimeMode } from "./runtime-mode.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import * as nativeInteractionBridge from "./native-interaction-bridge.js";
import { defaultGitHubReviewPolicy, type AskUserQuestionsInteraction } from "@paperclipai/shared";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { subscribeAllCompanyLiveEvents } from "../live-events.js";

import {
  db,
  externalTestDatabaseUrl,
  finishReviewResponse,
  placeWaitTurnInSetupTest,
  seedPriorCompletionReview,
  seedWaitTurn,
  temporary,
  useExternalChatWaitHarness,
} from "./__tests__/external-chat-wait-harness.js";

/**
 * Ours: a run leaves out an answer whose question or choice id holds a value registered for its task (withheld-answers.ts):
 * it fails the answer's wake delivery for that run (provider_input_id_holds_registered_value) and tells the person. An
 * external-chat continuation's chain proof (external-chat-question-response.ts) then reads that delivery. It must take one
 * this run failed that way as resolved and left out, so the run starts without the answer instead of failing at setup. The
 * answer itself is still never sent: runtime selection leaves it out (sendableInteractionResponses).
 * The fixture is upstream's external-chat question-response turn (external-chat-wait.integration.test.ts), copied unchanged:
 * upstream's own test files are not edited.
 */
describe("an external-chat continuation whose answer the run withheld", () => {
  useExternalChatWaitHarness();

  async function seedAnsweredChatTurn(
    provider: "telegram" | "discord" | "slack" = "telegram",
    target?: {
      fixture: Awaited<ReturnType<typeof seedWaitTurn>>;
      gate: Awaited<ReturnType<typeof seedPriorCompletionReview>>;
    },
    responseKind: "button" | "form" | "multi" = "button",
  ) {
    const fixture = target?.fixture ?? await seedWaitTurn(provider);
    const gate = target?.gate ?? await seedPriorCompletionReview(fixture);
    const [current] = await db
      .select()
      .from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, fixture.runId));
    const sourceRunId = randomUUID();
    const interactionId = randomUUID();
    const wakeId = randomUUID();
    const publicationId = randomUUID();
    const actionId = randomUUID();
    const formActionId = `pcfs:${"A".repeat(22)}`;
    const selectFieldId = `pcff:${"B".repeat(22)}`;
    const textFieldId = `pcff:${"C".repeat(22)}`;
    const selectValue = `pcfo:${"D".repeat(22)}`;
    const formExpiresAt = new Date(Date.now() + 60_000).toISOString();
    const interactionPayload =
      responseKind === "form"
        ? {
            version: 1 as const,
            questions: [
              {
                id: "environment",
                prompt: "Choose an environment",
                selectionMode: "single" as const,
                required: true,
                allowOther: false,
                options: [{ id: "cedar", label: "Cedar" }],
              },
              {
                id: "note",
                prompt: "Enter a release note",
                selectionMode: "single" as const,
                required: true,
                allowOther: true,
                options: [
                  {
                    id: "__paperclip_text__",
                    label: "Type an answer",
                    freeText: true,
                  },
                ],
              },
            ],
          }
        : {
            version: 1 as const,
            questions: [
              {
                id: "color",
                prompt: "Choose a color",
                selectionMode: responseKind === "multi" ? "multi" as const : "single" as const,
                required: true,
                allowOther: false,
                options: [
                  { id: "cobalt", label: "Cobalt" },
                  { id: "amber", label: "Amber" },
                ],
              },
            ],
          };
    const interactionResult =
      responseKind === "form"
        ? {
            version: 1 as const,
            answers: [
              { questionId: "environment", optionIds: ["cedar"] },
              {
                questionId: "note",
                optionIds: [],
                otherText: "cobalt lantern82",
              },
            ],
          }
        : {
            version: 1 as const,
            answers: [{ questionId: "color", optionIds: responseKind === "multi" ? ["cobalt", "amber"] : ["cobalt"] }],
          };
    await db.insert(heartbeatRuns).values({
      id: sourceRunId,
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      status: "succeeded",
      runtimeMode: "native",
      nativeIssueId: fixture.issueId,
      contextSnapshot: current!.contextSnapshot,
    });
    const [interaction] = await db
      .insert(issueThreadInteractions)
      .values({
        id: interactionId,
        companyId: fixture.companyId,
        issueId: fixture.issueId,
        kind: "ask_user_questions",
        status: "answered",
        sourceRunId,
        createdByAgentId: fixture.agentId,
        resolvedByUserId: fixture.userId,
        resolvedAt: new Date(),
        idempotencyKey: `color-${interactionId}`,
        payload: interactionPayload,
        result: interactionResult,
      })
      .returning();
    const [responseDelivery] = await db
      .insert(issueQuestionResponseDeliveries)
      .values({
        ...questionResponseDeliveryValues(
          interaction! as unknown as AskUserQuestionsInteraction,
        ),
        status: "fallback_queued",
        deliveryMode: "wake_fallback",
        targetRunId: fixture.runId,
        attemptCount: 1,
        acknowledgedAt: new Date(),
      })
      .returning();
    await db.insert(chatPublications).values({
      id: publicationId,
      companyId: fixture.companyId,
      endpointId: fixture.endpointId,
      conversationId: fixture.conversationId,
      issueId: fixture.issueId,
      state: "published",
      idempotencyKey: `card-${interactionId}`,
      providerMessageId: "question-card",
      publishedAt: new Date(),
      payload: { interactionId } as never,
    });
    await db.insert(chatActions).values({
      id: actionId,
      companyId: fixture.companyId,
      endpointId: fixture.endpointId,
      conversationId: fixture.conversationId,
      principalId: fixture.principalId,
      kind:
        responseKind === "form" ? "question_form_submit" : "question_answer",
      status: "processed",
      providerActionId:
        responseKind === "form" ? formActionId : `answer-${interactionId}`,
      payload:
        responseKind === "form"
          ? {
              version: 1,
              publicationId,
              interactionId,
              formActionId,
              expiresAt: formExpiresAt,
              fields: [
                {
                  fieldId: selectFieldId,
                  kind: "single_select",
                  questionId: "environment",
                  required: true,
                  options: [{ optionId: "cedar", value: selectValue }],
                },
                {
                  fieldId: textFieldId,
                  kind: "text",
                  questionId: "note",
                  required: true,
                  minLength: 0,
                  maxLength: 3_000,
                  inputType: "text",
                },
              ],
            }
          : {
              version: 1,
              interactionId,
              publicationId,
              questionId: "color",
              ...(responseKind === "multi" ? { selectionOptions: [{ value: "opaque-cobalt", optionId: "cobalt" }, { value: "opaque-amber", optionId: "amber" }], selectionValues: ["opaque-cobalt", "opaque-amber"] } : { optionId: "cobalt" }),
            },
      result:
        responseKind === "form"
          ? { code: "question_form_answered", interactionId }
          : { interactionId, interactionStatus: "answered" },
    });
    await db.insert(agentWakeupRequests).values({
      id: wakeId,
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      source: "automation",
      triggerDetail: "system",
      reason: "issue_commented",
      requestedByActorType: "user",
      requestedByActorId: fixture.userId,
      idempotencyKey: `question-response:${interactionId}`,
      status: "claimed",
      runId: fixture.runId,
      payload: {
        issueId: fixture.issueId,
        interactionId,
        sourceRunId,
        sourceCommentId: fixture.commentId,
        mutation: "interaction",
        externalChatContinuation: true,
      },
    });
    const context: Record<string, unknown> = {
      issueId: fixture.issueId,
      taskId: fixture.issueId,
      source: "issue.interaction.respond",
      wakeReason: "issue_commented",
      interactionId,
      interactionKind: "ask_user_questions",
      interactionStatus: "answered",
      sourceRunId,
      sourceCommentId: fixture.commentId,
      wakeCommentId: fixture.commentId,
      wakeCommentIds: [fixture.commentId],
      externalChatContinuation: true,
    };
    await db
      .update(heartbeatRuns)
      .set({ wakeupRequestId: wakeId, contextSnapshot: context, status: "running" })
      .where(eq(heartbeatRuns.id, fixture.runId));
    return {
      ...fixture,
      gate,
      context,
      interactionId,
      sourceRunId,
      responseDeliveryId: responseDelivery!.id,
      wakeId,
      publicationId,
      actionId,
    };
  }

  async function seedBoardAnsweredTurn(withLink = true, provider: "github" | "slack" | "imessage-photon" = "github", oversized = false, nativeSlackForm = false, delivered = true) {
    const fixture = await seedWaitTurn(provider);
    if (provider === "slack") {
      await db.update(chatEndpointResources).set({ type: "channel" }).where(eq(chatEndpointResources.id, fixture.resourceId));
      await db.update(chatConversations).set({ isDirectMessage: false }).where(eq(chatConversations.id, fixture.conversationId));
    }
    if (nativeSlackForm) {
      const [endpoint] = await db.select({ capabilities: chatEndpoints.capabilities }).from(chatEndpoints)
        .where(eq(chatEndpoints.id, fixture.endpointId));
      await db.update(chatEndpoints).set({ capabilities: { ...endpoint!.capabilities, cards: true, actions: true, modals: true } })
        .where(eq(chatEndpoints.id, fixture.endpointId));
    }
    const gate = await seedPriorCompletionReview(fixture);
    const [current] = await db
      .select()
      .from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, fixture.runId));
    const sourceRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: sourceRunId,
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      status: "succeeded",
      runtimeMode: "native",
      nativeIssueId: fixture.issueId,
      contextSnapshot: current!.contextSnapshot,
    });
    await db
      .update(chatEndpoints)
      .set({
        setup: {
          step: "complete",
          runtimeGeneration: 1,
        } as typeof chatEndpoints.$inferInsert.setup,
      })
      .where(eq(chatEndpoints.id, fixture.endpointId));
    await db
      .update(chatDeliveries)
      .set({
        normalizedEvent: {
          runtimeContext: {
            generation: 1,
            credentialFingerprint: "a".repeat(64),
          },
        },
      })
      .where(eq(chatDeliveries.id, fixture.deliveryId));
    const interactionSvc = issueThreadInteractionService(db);
    const previousPublicUrl = process.env.PAPERCLIP_PUBLIC_URL;
    process.env.PAPERCLIP_PUBLIC_URL = withLink
      ? "https://board.paperclip.example"
      : "http://127.0.0.1:3103";
    let interaction: Awaited<ReturnType<typeof interactionSvc.create>>;
    try {
      interaction = await interactionSvc.create(
        { id: fixture.issueId, companyId: fixture.companyId },
        {
          kind: "ask_user_questions",
          sourceRunId,
          continuationPolicy: "wake_assignee",
          payload: nativeSlackForm ? {
            version: 1,
            questionSet: {
              schema: "paperclip.question_set.v1",
              questions: [{ id: "color", prompt: "Name a color", required: true, answerMode: "text" }],
            },
          } : {
            version: 1,
            questions: [
              {
                id: "color",
                prompt: "Choose a color",
                // Multi-select plus a custom answer intentionally needs Board.
                selectionMode: provider === "slack" ? "multi" : "single",
                required: true,
                allowOther: provider === "slack" && !oversized,
                options: [
                  { id: "cobalt", label: "Cobalt" },
                  { id: "amber", label: "Amber" },
                  ...(oversized ? Array.from({ length: 9 }, (_, index) => ({
                    id: `option-${index}`, label: `Option ${index}`, description: "Detail ".repeat(550),
                  })) : []),
                ],
              },
            ],
          },
        },
        { agentId: fixture.agentId, runId: sourceRunId },
      );
    } finally {
      if (previousPublicUrl === undefined)
        delete process.env.PAPERCLIP_PUBLIC_URL;
      else process.env.PAPERCLIP_PUBLIC_URL = previousPublicUrl;
    }
    const publicationKey = `interaction:${interaction.id}:${fixture.endpointId}`;
    const [publication] = delivered
      ? await db
          .update(chatPublications)
          .set({
            state: "published",
            providerMessageId: `${provider}-question`,
            publishedAt: new Date(),
          })
          .where(eq(chatPublications.idempotencyKey, publicationKey))
          .returning()
      : await db
          .select()
          .from(chatPublications)
          .where(eq(chatPublications.idempotencyKey, publicationKey));
    expect(publication).toBeTruthy();
    await interactionSvc.answerQuestions(
      { id: fixture.issueId, companyId: fixture.companyId },
      interaction.id,
      { answers: [nativeSlackForm ? { questionId: "color", optionIds: [], otherText: "cobalt" } : { questionId: "color", optionIds: ["cobalt"] }] },
      { userId: fixture.userId },
    );
    const [delivery] = await db
      .update(issueQuestionResponseDeliveries)
      .set({
        status: "fallback_queued",
        deliveryMode: "wake_fallback",
        targetRunId: fixture.runId,
        attemptCount: 1,
        acknowledgedAt: new Date(),
      })
      .where(eq(issueQuestionResponseDeliveries.interactionId, interaction.id))
      .returning();
    const wakeId = randomUUID();
    await db.insert(agentWakeupRequests).values({
      id: wakeId,
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      source: "automation",
      triggerDetail: "system",
      reason: "issue_commented",
      requestedByActorType: "user",
      requestedByActorId: fixture.userId,
      idempotencyKey: `question-response:${interaction.id}`,
      status: "claimed",
      runId: fixture.runId,
      payload: {
        issueId: fixture.issueId,
        interactionId: interaction.id,
        sourceRunId,
        sourceCommentId: fixture.commentId,
        mutation: "interaction",
        externalChatContinuation: true,
      },
    });
    const context: Record<string, unknown> = {
      issueId: fixture.issueId,
      taskId: fixture.issueId,
      source: "issue.interaction.respond",
      wakeReason: "issue_commented",
      interactionId: interaction.id,
      interactionKind: "ask_user_questions",
      interactionStatus: "answered",
      sourceRunId,
      sourceCommentId: fixture.commentId,
      wakeCommentId: fixture.commentId,
      wakeCommentIds: [fixture.commentId],
      externalChatContinuation: true,
    };
    await db
      .update(heartbeatRuns)
      .set({
        wakeupRequestId: wakeId,
        contextSnapshot: context,
        status: "running",
      })
      .where(eq(heartbeatRuns.id, fixture.runId));
    return {
      ...fixture,
      gate,
      context,
      sourceRunId,
      interactionId: interaction.id,
      publicationId: publication!.id,
      responseDeliveryId: delivery!.id,
      wakeId,
    };
  }

  async function attestAnswer(
    fixture:
      | Awaited<ReturnType<typeof seedAnsweredChatTurn>>
      | Awaited<ReturnType<typeof seedBoardAnsweredTurn>>,
  ) {
    expect(
      await attestReviewedExternalChatRun({
        db,
        ...fixture,
        contextSnapshot: fixture.context,
      }),
    ).toBe(true);
    expect(fixture.context.paperclipExternalChatQuestionResponse).toMatchObject(
      {
        schema: "paperclip.external_chat_question_response.v1",
        interactionId: fixture.interactionId,
        sourceRunId: fixture.sourceRunId,
        responseDeliveryId: fixture.responseDeliveryId,
      },
    );
    fixture.context.paperclipExternalChatExecutionBound = true;
    const wake = await buildPaperclipWakePayload({
      db,
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      runId: fixture.runId,
      contextSnapshot: fixture.context,
    });
    fixture.context.paperclipWake = wake;
    await db
      .update(heartbeatRuns)
      .set({ contextSnapshot: fixture.context })
      .where(eq(heartbeatRuns.id, fixture.runId));
    return wake;
  }

  it.each([true, false])("runtime selection preserves the verified GitHub contract (withheld: %s)", async withheld => {
    const f = await seedBoardAnsweredTurn();
    const paperclipWakePayload = await attestAnswer(f);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [lease] = await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: f.runId }).returning();
    // Selection materializes read-only instruction bundles. Keep them in this test's private home.
    const home = createIsolatedTestHome();
    const previous = process.env.PAPERCLIP_HOME;
    try {
      process.env.PAPERCLIP_HOME = home.home;
      if (withheld) await createRunSecretRedactionRegistry(db).register(f.companyId, f.runId, "cobalt");
      const selected = await selectHeartbeatRuntime(db, {
        run: run!, agent: agent!, nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run!, enabled: true,
          runtimeConfig: {}, adapterConfig: agent!.adapterConfig, agent: agent!, issue: issue!, target: null, workspaceId: null }),
        task: { issueRef: issue!, issueContext: null, context: f.context, executionContinuation: null,
          safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload, acceptedPlanContinuationWake: false },
        session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: null,
          isFailedChatRunRetry: false, getFreshSessionHandoff: undefined },
        workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: home.home, repoUrl: null, repoRef: null, branchName: null },
          executionTarget: null, isDotRun: false, projectRepositoryPaths: [], activeEnvironmentLease: { lease: toEnvironmentLease(lease!) } },
        config: { runtimeConfig: {}, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined,
          issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
        recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc: issueService(db), runtimeEnv: {},
        onAdapterEvent: async () => {}, onNativeLifecycleSelected() {}, onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {},
      });
      if (!selected.selected || !selected.nativeExecution) throw new Error("native execution missing");
      const { task, interactionResponses } = selected.nativeExecution;
      const [delivery] = await db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.id, f.responseDeliveryId));
      expect({ title: task.title, description: task.description, github: task.prompt.includes("GitHub publication uses"),
        accepted: task.prompt.includes("accepted answer delivery"), authoritative: task.prompt.includes("The answer below is authoritative"),
        omitted: /answer was withheld/i.test(task.prompt), responses: interactionResponses.length, status: delivery?.status }).toEqual({
        title: "External chat follow-up", description: null, github: true, accepted: !withheld, authoritative: !withheld,
        omitted: withheld, responses: withheld ? 0 : 1, status: withheld ? "failed" : "fallback_queued",
      });
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = previous;
      home.cleanup();
    }
  }, 60_000);

  it.each(["github", "telegram"] as const)("a withheld %s answer keeps the verified channel contract without claiming delivery", async provider => {
    const f = provider === "github" ? await seedBoardAnsweredTurn() : await seedAnsweredChatTurn(provider);
    await attestAnswer(f);
    const scope = { companyId: f.companyId, issueId: f.issueId, runId: f.runId };
    const build = async (omitProof = false) => {
      const verified = await materializeExternalChatQuestionResponseInput({ db, binding: f, contextSnapshot: f.context });
      const mask = await providerInputRedactor(db, scope);
      const kept = await sendableInteractionResponses(db, mask, verified, scope);
      const withheldExternalChatAnswer = !omitProof && verified.at(-1)?.interactionId === f.interactionId
        && !kept.some(response => response.interactionId === f.interactionId);
      return buildNativeExecutionInput({ ...scope, agentId: f.agentId,
        issue: { id: f.issueId, identifier: "CHAT-1", title: "Old title", description: "Old brief", workMode: "standard" },
        taskPrompt: "Continue the conversation.", wakePayload: mask(f.context.paperclipWake),
        workspace: { id: f.runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        normalizedSessionId: randomUUID(), provider: "codex", runtimeContext: nativeRuntimeContextFixture(),
        completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Continue", criteria: [{ id: "reply", requirement: "Reply" }] } },
        interactionResponses: kept, ...{ withheldExternalChatAnswer },
      });
    };
    const before = await build();
    expect(before.task.title).toBe("External chat follow-up");
    expect(before.task.prompt).toContain("The answer below is authoritative");
    expect(before.interactionResponses.map(answer => answer.interactionId)).toEqual([f.interactionId]);
    await createRunSecretRedactionRegistry(db).register(f.companyId, f.runId, "cobalt");
    const after = await build();
    expect(after.interactionResponses).toEqual([]);
    const [delivery] = await db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.id, f.responseDeliveryId));
    expect(delivery).toMatchObject({ status: "failed", targetRunId: f.runId, lastErrorCode: PROVIDER_INPUT_ID_HOLDS_VALUE });
    expect((await build(true)).task.title).toBe("Old title"); // Empty responses alone do not attest withholding.
    expect({ title: after.task.title, description: after.task.description, contract: after.task.prompt.includes("External chat answered-question contract"),
      withheld: /answer was withheld/i.test(after.task.prompt), publication: after.task.prompt.includes("GitHub publication uses"),
      falseClaim: /authoritative answer below|answer below is authoritative|accepted answer delivery/i.test(after.task.prompt),
      exposed: after.task.prompt.includes(f.interactionId) || /cobalt/i.test(after.task.prompt) }).toEqual({
      title: "External chat follow-up", description: null, contract: true, withheld: true,
      publication: provider === "github", falseClaim: false, exposed: false,
    });
  }, 60_000);

  it("RED: a question answered in the chat whose choice id holds a registered value: the run's input resolves, without the answer", async () => {
    const fixture = await seedAnsweredChatTurn();
    await attestAnswer(fixture);
    const read = () => materializeExternalChatQuestionResponseInput({ db, binding: fixture, contextSnapshot: fixture.context })
      .then(responses => ({ resolves: true, interactionIds: responses.map(response => response.interactionId), responses }),
        (error: Error) => ({ resolves: false, error: error.message, interactionIds: [] as string[], responses: [] }));
    const before = await read();
    // The chosen option's id holds a value registered for the run: the run's continuation leaves the answer out and fails its
    // wake delivery for this run, as the withholding does (withheld-answers.ts).
    await createRunSecretRedactionRegistry(db).register(fixture.companyId, fixture.runId, "cobalt");
    await failRefusedWakeAnswers(db, { companyId: fixture.companyId, runId: fixture.runId,
      errorCode: PROVIDER_INPUT_ID_HOLDS_VALUE, interactionIds: [fixture.interactionId] });
    const [delivery] = await db.select().from(issueQuestionResponseDeliveries)
      .where(eq(issueQuestionResponseDeliveries.id, fixture.responseDeliveryId));
    const after = await read();
    const scope = { companyId: fixture.companyId, issueId: fixture.issueId, runId: fixture.runId };
    const sent = after.resolves ? await sendableInteractionResponses(db, await providerInputRedactor(db, scope), after.responses, scope) : null;
    expect({ before: before.interactionIds, delivery: [delivery!.status, delivery!.lastErrorCode],
      after: after.resolves ? "resolves" : (after as { error?: string }).error, sent: sent?.map(response => response.interactionId) ?? null })
      .toEqual({ before: [fixture.interactionId], delivery: ["failed", PROVIDER_INPUT_ID_HOLDS_VALUE], after: "resolves", sent: [] });
  }, 60_000);
});
