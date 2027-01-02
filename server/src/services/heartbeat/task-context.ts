import { createHash } from "node:crypto";
import { logger } from "../../middleware/logger.js";
import { and, eq, inArray, ne, or, sql } from "drizzle-orm";
import { companies, heartbeatRuns as heartbeatRunsTable, issues as issuesTable } from "@paperclipai/db";
import { readOnboardingWelcomeAnswer } from "../onboarding-interview.js";
import type { Db, agents, agentTaskSessions, heartbeatRuns } from "@paperclipai/db";
import { AUTOMATION_CONVERSATION_ORIGIN_KIND, FAST_RESPONSE_AGENT_GUIDANCE, ONBOARDING_CHAT_ORIGIN_KIND, ONBOARDING_FIRST_TASK_ORIGIN_KIND, RESPONSIBILITY_BAR_ORIGIN_KIND, RESPONSIBILITY_DASHBOARD_ORIGIN_KIND, RESPONSIBILITY_STATUS_UPDATE_ORIGIN_KIND, fastResponseHistoryBody, isValidIanaTimeZone } from "@paperclipai/shared";
import type { PaperclipTurnContext } from "@paperclipai/adapter-utils/server-utils";
import { parseObject } from "../../adapters/utils.js";
import { isConversation } from "../agent-conversations.js";
import { chatCompletionInstruction } from "../chat-completion-delivery.js";
import { getConversationConfirmationContext } from "../conversation-confirmation-context.js";
import { buildExecutionContinuation, submitsNoTaskOpening } from "../execution-continuation.js";
import { confirmationTurns, repeatedRunId } from "../queued-interaction-response.js";
import { ACCEPTED_CONFIRMATION_WAKE_FIELDS } from "../stopped-accepted-confirmation.js";
import { leaveOutRefusedSelection, withholdUnsendableAnswers } from "../withheld-answers.js";
import { getIssueContinuationSummaryDocument } from "../issue-continuation-summary.js";
import type { issueService } from "../issues.js";
import { createRunSecretRedactionRegistry, redactRegisteredSecretValues } from "../run-secret-redaction.js";
import { forbidden } from "../../errors.js";
import { bindProviderField, maskProviderContext, type ProviderExcerpts } from "../provider-input-redaction.js";
import { isLowTrustQuarantined, redactQuarantinedBodyForHigherTrust, sanitizeQuarantinedCommentForHigherTrust } from "../source-trust.js";
import { getTaskPlanContext } from "../task-plan-context.js";
import { loadResponsibilityBarGuidance } from "../responsibility-bar-guidance.js";
import { loadAutomationConversationGuidance } from "../automation-conversation-guidance.js";
import { loadPrimaryAgentLinkGuidance } from "../primary-agent-link-guidance.js";
import { loadDashboardConversationGuidance } from "../responsibility-dashboard-guidance.js";
import { loadStatusRefreshReminder, loadStatusUpdateGuidance } from "../responsibility-status-guidance.js";
import { loadResponsibilityStandardsForIssueInTx } from "../coordination/responsibility-access.js";
import { loadStandingCheckGuidance } from "../routine-standing-checks.js";
import type { TrustPresetResolution } from "../trust-preset-resolver.js";
import { liveVoiceExecutionGuidance } from "../voice/voice-execution-guidance.js";
import { buildPaperclipWakePayload, ConfigurationIncompleteFailure, readHeartbeatWakeComments, PAPERCLIP_WAKE_PAYLOAD_KEY, type createHeartbeatRunPreparation } from "./run-preparation.js";
import { buildPaperclipTaskMarkdown } from "./task-markdown.js";
import { PROMPT_SECTIONS_BEYOND_TASK_KEY, promptSectionsBeyondTask } from "../managed-ai-session-personal-use.js";
import { deriveCommentId, extractWakeCommentIds } from "../../modules/run-dispatch/index.js";
import { workspacePreferenceService } from "../workspace-preferences.js";
import { heartbeatExternalProvider } from "./external-provider.js";
import { readNativeReviewAssignmentContext } from "../native-runtime/native-review-participant.js";
import { runPaperclipScriptEnabled } from "../native-runtime/run-paperclip-script-switch.js";

type RunPreparation = ReturnType<typeof createHeartbeatRunPreparation>;
type IssueContext = NonNullable<Awaited<ReturnType<RunPreparation["getIssueExecutionContext"]>>>;

export interface HeartbeatTaskContextInput {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id"> &
    Partial<Pick<typeof heartbeatRuns.$inferSelect, "runtimeMode" | "runnerProfileJson" | "responsibleUserId">>;
  agent: Pick<typeof agents.$inferSelect, "id" | "companyId" | "adapterType"> &
    Partial<Pick<typeof agents.$inferSelect, "adapterConfig">>;
  task: {
    issueRef: Pick<IssueContext,
      "id" | "identifier" | "title" | "status" | "priority" | "workMode" |
      "conversationAgentId" | "description" | "projectId"> | null;
    issueContext: IssueContext | null;
    context: Record<string, unknown>;
    taskSession: Pick<typeof agentTaskSessions.$inferSelect, "lastRunId"> & Partial<Pick<typeof agentTaskSessions.$inferSelect, "sessionParamsJson" | "sessionDisplayId">> | null;
  };
  policy: {
    recovering?: boolean;
    trustPreset: Pick<TrustPresetResolution, "kind">;
    experimentalInstanceSettings: { enableSimplifiedEnglishInteractions?: boolean; enableConferenceRoomChat?: boolean; enableStatusCards?: boolean; enableResponsibilities?: boolean; enableCodeMode?: boolean; enableInteractiveDecisionViews?: boolean };
  };
  /** Fork: the start's own table, when its caller opened one (keepMaskedTexts). */
  providerExcerpts?: ProviderExcerpts;
  services: {
    issuesSvc: Pick<ReturnType<typeof issueService>, "getAncestors">;
    getPinnedSkillTestContext: RunPreparation["getPinnedSkillTestContext"];
  };
}

function unwrapSettled<T>(result: PromiseSettledResult<T>): T {
  if (result.status === "rejected") throw result.reason;
  return result.value;
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}

/** Name the tasks to re-read, not the internal runs holding them. */
async function tasksHeldByOtherRuns(db: Db, input: { companyId: string; agentId: string; runId: string; issueId: string | null }) {
  const rows = await db.select({ identifier: issuesTable.identifier, id: issuesTable.id })
    .from(issuesTable)
    .innerJoin(heartbeatRunsTable, or(eq(heartbeatRunsTable.id, issuesTable.executionRunId), eq(heartbeatRunsTable.id, issuesTable.checkoutRunId)))
    .where(and(eq(issuesTable.companyId, input.companyId), eq(heartbeatRunsTable.companyId, input.companyId),
      eq(heartbeatRunsTable.agentId, input.agentId), ne(heartbeatRunsTable.id, input.runId),
      inArray(heartbeatRunsTable.status, ["queued", "running"]),
      input.issueId ? ne(issuesTable.id, input.issueId) : sql`true`))
    .orderBy(issuesTable.id).limit(5);
  if (!rows.length) return null;
  return [
    "Tasks another run of yours holds (server-generated):",
    ...rows.map(row => `- ${row.identifier ?? row.id}: another run may change it while you work.`),
    "Your own change to such a task can be refused, and that run may take the same step itself. Before you tell anyone what was or was not done on one of these tasks, read the task again and report what it shows now.",
  ].join("\n");
}

/** Rebuilds task prompt fields on the run's context; acquires no execution resources. */
export async function prepareHeartbeatTaskContext(db: Db, input: HeartbeatTaskContextInput) {
  const { run, agent } = input;
  const { issueRef, issueContext, context, taskSession } = input.task;
  let excludedHistoryIds: ReadonlySet<string> | undefined;
  const { trustPreset, experimentalInstanceSettings } = input.policy;
  const { issuesSvc, getPinnedSkillTestContext } = input.services;
  const admittedScope = parseObject(context.paperclipAgentJwtScope);
  if (!input.policy.recovering || (admittedScope.kind !== "standard" && admittedScope.kind !== "skill_test")) {
    const savedIssue = parseObject(context.paperclipIssue);
    const skillTest = input.policy.recovering
      ? savedIssue.workMode === "skill_test" || Boolean(context.paperclipSkillTest)
      : issueRef?.workMode === "skill_test";
    context.paperclipAgentJwtScope = skillTest && issueRef
      ? { kind: "skill_test", issueId: issueRef.id }
      : { kind: "standard" };
  }
  const isSkillTest = parseObject(context.paperclipAgentJwtScope).kind === "skill_test";
  const exposeLowTrustRaw = trustPreset.kind === "low_trust_review";
  if (!exposeLowTrustRaw && isLowTrustQuarantined(issueContext?.sourceTrust)) {
    throw forbidden(
      "This task is quarantined low-trust output and requires human promotion before a standard agent can run it.",
    );
  }
  const wakeCommentId = deriveCommentId(context, null);
  const commentIds = [...new Set([...extractWakeCommentIds(context), ...(wakeCommentId ? [wakeCommentId] : [])])];
  const onboardingChat = issueContext?.originKind === ONBOARDING_CHAT_ORIGIN_KIND;
  const interactionId = readNonEmptyString(context.interactionId);
  // Read when it's needed: a Retry's card can fall away while the opening is prepared.
  const acceptedPlan = () => {
    const accepted = parseObject(
      parseObject(context.planReviewInteraction).acceptedTargetRevision,
    );
    const revisionId = readNonEmptyString(accepted.revisionId);
    if (!revisionId) return null;
    return {
      documentId: readNonEmptyString(accepted.documentId),
      revisionId,
      revisionNumber:
        typeof accepted.revisionNumber === "number"
          ? accepted.revisionNumber
          : null,
    };
  };

  const summaryPromise = issueRef && !isConversation(issueContext)
    ? getIssueContinuationSummaryDocument(db, issueRef.id)
    : Promise.resolve(null);
  // Skip the ancestor lookup query completely when issueContext already proves
  // parentId is null (all chat conversations and root issues), or pass the known
  // parentId so getAncestors skips its initial parent_id lookup query.
  const ancestorsPromise = !issueRef
    ? Promise.resolve([])
    : issueContext && issueContext.id === issueRef.id
      ? issueContext.parentId === null
        ? Promise.resolve([])
        : issuesSvc.getAncestors(issueRef.id, { parentId: issueContext.parentId })
      : issuesSvc.getAncestors(issueRef.id);
  const pinnedSkillTestPromise = isSkillTest && issueRef
    ? getPinnedSkillTestContext(agent.companyId, issueRef.id)
    : Promise.resolve(null);
  const wakeCommentsPromise = readHeartbeatWakeComments(
    db,
    agent.companyId,
    readNonEmptyString(context.issueId),
    commentIds,
    agent.id,
  );
  const issueRedactionValuesPromise = issueRef
    ? createRunSecretRedactionRegistry(db).redactionValuesForIssue(agent.companyId, issueRef.id)
    : Promise.resolve<string[]>([]);

  // Fork: the native continuation read state and the parked-input opening are written to the run's own context.
  delete context.nativeContinuationReadState;
  let parkedWithheld: string[] = [];
  const providerExcerpts: ProviderExcerpts = input.providerExcerpts ?? new WeakMap();
  const loadContinuationAndWake = async () => {
    const [summaryRead, wakeCommentsRead, pinnedRead] = await Promise.allSettled([
      summaryPromise,
      wakeCommentsPromise,
      isSkillTest ? pinnedSkillTestPromise : Promise.resolve(null),
    ]);
    if (summaryRead.status === "rejected" || wakeCommentsRead.status === "rejected") {
      return null;
    }
    if (isSkillTest && (pinnedRead.status === "rejected" || !pinnedRead.value)) {
      return null;
    }
    const continuationSummaryValue = summaryRead.value;
    const safeContinuationSummaryValue =
      continuationSummaryValue && !exposeLowTrustRaw
        ? redactQuarantinedBodyForHigherTrust(continuationSummaryValue)
        : continuationSummaryValue;
    // A checkbox confirmation's selection whose option ids hold a registered value is left out, as its card is, before any
    // copy of the context is built or masked.
    if (issueRef) await leaveOutRefusedSelection(db, { companyId: agent.companyId, issueId: issueRef.id, runId: run.id }, context);
    if (issueRef) {
      const cards = Array.isArray(context.interactionIds) ? context.interactionIds.filter((id): id is string => typeof id === "string") : [];
      // Only the assignee's run that opens the task's work can carry one out, not one that controls the session.
      const works = agent.adapterType === "paperclip_runner" && !input.policy.recovering && !submitsNoTaskOpening(context);
      // Read once: the opening names these cards and the continuation leaves the same ones out, whatever happens to their starts meanwhile.
      const turns = await confirmationTurns(db, { companyId: agent.companyId, issueId: issueRef.id, runId: run.id, mode: issueRef.workMode === "planning" && isConversation(issueContext) ? "standard" : issueRef.workMode,
        personId: works && issueContext?.assigneeAgentId === agent.id ? run.responsibleUserId ?? null : null, commentIds,
        repeatsRunId: repeatedRunId(context),
        startedFor: interactionId, ownIds: interactionId ? [interactionId, ...cards] : cards });
      // An accepted confirmation that this run takes along comes as its own turn would have brought it: a kept
      // conversation is given only what is new, and that start never told it. Other adapters get every decision in each turn's text.
      const dropped = (id: string) => turns.past.includes(id) || turns.held.includes(id);
      const kept = cards.filter(id => !dropped(id));
      if (turns.bring.length || kept.length < cards.length) context.interactionIds = [...kept, ...turns.bring];
      // The same run can be prepared again, and then the card isn't on its context any more.
      const ended = parseObject(context.confirmationTurns).ended;
      if (!turns.ended && Array.isArray(ended)) turns.ended = ended.filter((id): id is string => turns.past.includes(id as string));
      // A Retry puts the card back as the one it was started for (buildAcceptedConfirmationWakeFields).
      if (interactionId && dropped(interactionId)) for (const field of ACCEPTED_CONFIRMATION_WAKE_FIELDS) delete context[field];
      if (agent.adapterType === "paperclip_runner") context.confirmationTurns = turns;
      else context.confirmationTurns = { later: turns.later };
    }
    const continuationContext: Record<string, unknown> = { ...context };
    if (continuationSummaryValue) {
      continuationContext.paperclipContinuationSummary = {
        key: safeContinuationSummaryValue!.key,
        title: safeContinuationSummaryValue!.title,
        body: safeContinuationSummaryValue!.body,
        sourceTrust: safeContinuationSummaryValue!.sourceTrust ?? null,
        updatedAt: safeContinuationSummaryValue!.updatedAt.toISOString(),
      };
    } else {
      delete continuationContext.paperclipContinuationSummary;
    }
    if (isSkillTest && pinnedRead.status === "fulfilled" && pinnedRead.value) {
      continuationContext.paperclipSkillTest = {
        ...pinnedRead.value,
        directive:
          "Use this pinned file inventory as the exact skill revision under test, regardless of synced runtime skills.",
      };
    } else {
      delete continuationContext.paperclipSkillTest;
    }
    const executionContinuationPromise =
      issueRef && !isConversation(issueContext) && issueContext?.assigneeAgentId === agent.id
        ? buildExecutionContinuation({
            db,
            companyId: agent.companyId,
            issueId: issueRef.id,
            agentId: agent.id,
            runId: run.id,
            context: continuationContext,
            onHistoryExclusions: ids => { excludedHistoryIds = ids; },
            previousContextRunId: taskSession?.lastRunId,
            nativeSessionId: agent.adapterType === "paperclip_runner" ? readNonEmptyString(parseObject(taskSession?.sessionParamsJson).sessionId) : null,
            nativeProviderSessionId: agent.adapterType === "paperclip_runner" ? taskSession?.sessionDisplayId : null,
            summary: safeContinuationSummaryValue?.body ?? null,
            exposeLowTrustRaw,
            ...(agent.adapterType === "paperclip_runner" ? { onNativeReadState: state => { context.nativeContinuationReadState = state; } } : {}),
          // Ours: an answer whose question or choice id holds a registered value is left out, with an id-free marker, so
          // the task keeps running (withheld-answers.ts). The wake payload awaits this same promise.
          }).then(built => withholdUnsendableAnswers(db, built, { companyId: agent.companyId, issueId: issueRef.id, runId: run.id }))
        : Promise.resolve(null);
    const [executionContinuationRes, paperclipWakePayloadRes] = await Promise.allSettled([
      executionContinuationPromise,
      buildPaperclipWakePayload({
        db,
        providerExcerpts,
        companyId: agent.companyId,
        agentId: agent.id,
        runId: run.id,
        contextSnapshot: continuationContext,
        executionContinuationPromise,
        wakeCommentRows: wakeCommentsRead.value,
        // Fork (c8abfb0a): a failed start's parked messages open the turn that runs.
        onParkedInputOpening: ({ withheldCommentIds, ...opening }) => {
          context.parkedInputOpening = { runId: run.id, ...opening };
          parkedWithheld = withheldCommentIds;
        },
        continuationSummary: continuationSummaryValue,
        issueSummary: issueRef
          ? {
              id: issueRef.id,
              identifier: issueRef.identifier,
              title: issueRef.title,
              description: issueContext?.description ?? null,
              status: issueRef.status,
              priority: issueRef.priority,
              workMode: issueRef.workMode,
              projectId: issueRef.projectId,
              executionPolicy: issueContext?.executionPolicy ?? null,
              originKind: issueContext?.originKind ?? null,
            }
          : null,
        exposeLowTrustRaw,
        // Fork: no run is told how to write. A saved "on" for this setting is ignored, and no screen offers it.
        simplifiedEnglishInteractions: false,
      }),
    ]);
    if (executionContinuationRes.status === "rejected") throw executionContinuationRes.reason;
    if (paperclipWakePayloadRes.status === "rejected") throw paperclipWakePayloadRes.reason;
    const executionContinuation = executionContinuationRes.value;
    continuationContext.executionContinuation = executionContinuation;
    const paperclipWakePayload = paperclipWakePayloadRes.value;
    return { executionContinuation, paperclipWakePayload };
  };

  const opening = loadContinuationAndWake();
  const [
    summary,
    ancestors,
    pinnedSkillTestRead,
    wakeComments,
    continuationAndWakeResult,
    liveVoiceGuidanceResult,
    conversationOwnerPreferenceResult,
    chatCompanyResult,
    welcomeResult,
    responsibilityBarGuidanceResult,
    automationConversationGuidanceResult,
    responsibilityStatusUpdateGuidanceResult,
    responsibilityDashboardGuidanceResult,
    responsibilityStatusReminderResult,
    responsibilityStandardsGuidanceResult,
    conversationConfirmationsResult,
    taskPlanResult,
    standingChecksResult,
    issueRedactionValuesResult,
    heldElsewhereResult,
    primaryAgentLinkGuidanceResult,
  ] = await Promise.allSettled([
    summaryPromise,
    ancestorsPromise,
    pinnedSkillTestPromise,
    wakeCommentsPromise,
    opening,
    issueContext?.chatAssignedAgentId === agent.id && issueContext.chatProvider === "speko"
      ? liveVoiceExecutionGuidance(db, { companyId: agent.companyId, issueId: issueContext.id, agentId: agent.id })
      : Promise.resolve(null),
    isConversation(issueContext) && issueContext?.conversationUserId && !input.policy.recovering
      ? workspacePreferenceService(db).get(issueContext.conversationUserId)
      : Promise.resolve(null),
    issueRef?.conversationAgentId && !issueRef.identifier
      ? db.select({ issuePrefix: companies.issuePrefix }).from(companies).where(eq(companies.id, agent.companyId)).then((rows) => rows[0])
      : Promise.resolve(undefined),
    onboardingChat && issueRef && interactionId
      && context.interactionKind === "ask_user_questions" && context.interactionStatus === "answered"
      ? readOnboardingWelcomeAnswer(db, { companyId: agent.companyId, agentId: agent.id, issueId: issueRef.id, interactionId })
      : Promise.resolve(null),
    experimentalInstanceSettings.enableResponsibilities === true && issueRef && issueContext
      && issueContext.originKind === RESPONSIBILITY_BAR_ORIGIN_KIND
      ? loadResponsibilityBarGuidance(db, {
        issue: {
          id: issueRef.id,
          companyId: agent.companyId,
          originKind: issueContext.originKind,
          originId: issueContext.originId ?? null,
          assigneeAgentId: issueContext.assigneeAgentId ?? null,
        },
        agentId: agent.id,
      })
      : Promise.resolve(null),
    experimentalInstanceSettings.enableResponsibilities === true && issueRef && issueContext
      && issueContext.originKind === AUTOMATION_CONVERSATION_ORIGIN_KIND
      ? loadAutomationConversationGuidance(db, {
        issue: {
          id: issueRef.id,
          companyId: agent.companyId,
          originKind: issueContext.originKind,
          originId: issueContext.originId ?? null,
          assigneeAgentId: issueContext.assigneeAgentId ?? null,
        },
        agentId: agent.id,
      })
      : Promise.resolve(null),
    experimentalInstanceSettings.enableResponsibilities === true && issueRef && issueContext
      && issueContext.originKind === RESPONSIBILITY_STATUS_UPDATE_ORIGIN_KIND
      ? loadStatusUpdateGuidance(db, {
        issue: {
          id: issueRef.id,
          companyId: agent.companyId,
          originKind: issueContext.originKind,
          originId: issueContext.originId ?? null,
          assigneeAgentId: issueContext.assigneeAgentId ?? null,
        },
        agentId: agent.id,
        runId: run.id,
      })
      : Promise.resolve(null),
    experimentalInstanceSettings.enableResponsibilities === true && issueRef && issueContext
      && issueContext.originKind === RESPONSIBILITY_DASHBOARD_ORIGIN_KIND
      ? loadDashboardConversationGuidance(db, {
        issue: {
          id: issueRef.id,
          companyId: agent.companyId,
          originKind: issueContext.originKind,
          originId: issueContext.originId ?? null,
          assigneeAgentId: issueContext.assigneeAgentId ?? null,
        },
        agentId: agent.id,
      })
      : Promise.resolve(null),
    experimentalInstanceSettings.enableResponsibilities === true && issueRef && issueContext
      && !isConversation(issueContext) && (issueRef.workMode ?? "standard") === "standard"
      && issueContext.originKind !== RESPONSIBILITY_STATUS_UPDATE_ORIGIN_KIND
      ? loadStatusRefreshReminder(db, {
        issue: {
          id: issueRef.id,
          companyId: agent.companyId,
          projectId: issueRef.projectId ?? null,
          originKind: issueContext.originKind ?? null,
          assigneeAgentId: issueContext.assigneeAgentId ?? null,
        },
        agentId: agent.id,
      })
      : Promise.resolve(null),
    experimentalInstanceSettings.enableResponsibilities === true &&
      issueRef &&
      issueContext &&
      !isConversation(issueContext)
      ? loadResponsibilityStandardsForIssueInTx(db, agent.companyId, issueRef.id, {
          actorType: "agent",
          actorId: agent.id,
          userId: null,
          agentId: agent.id,
          isInstanceAdmin: false,
          isLocalImplicit: false,
        }).then((items) =>
          items.length > 0
            ? items
                .map(
                  (item) =>
                    `<responsibility_standards title=${JSON.stringify(item.title)}>\n${item.standardsMarkdown.trim()}\n</responsibility_standards>`,
                )
                .join("\n\n")
            : null,
        )
      : Promise.resolve(null),
    issueRef && isConversation(issueContext)
      ? getConversationConfirmationContext({ db, companyId: agent.companyId, issueId: issueRef.id, agentId: agent.id })
      : Promise.resolve(null),
    issueRef && !isConversation(issueContext)
      ? (acceptedPlan() ? opening : Promise.resolve(null)).then(() => getTaskPlanContext({
          db,
          companyId: agent.companyId,
          issueId: issueRef.id,
          approvedRevisionId: acceptedPlan()?.revisionId,
          exposeLowTrustRaw,
        }))
      : Promise.resolve(null),
    !issueRef && experimentalInstanceSettings.enableResponsibilities === true
      && readNonEmptyString(context.wakeReason) === "heartbeat_timer"
      ? loadStandingCheckGuidance(db, { companyId: agent.companyId, agentId: agent.id })
      : Promise.resolve(null),
    issueRedactionValuesPromise,
    tasksHeldByOtherRuns(db, { companyId: agent.companyId, agentId: agent.id, runId: run.id, issueId: issueRef?.id ?? null }),
    issueContext
      ? loadPrimaryAgentLinkGuidance(db, { companyId: agent.companyId, agentId: agent.id, issue: {
          id: issueContext.id, originKind: issueContext.originKind ?? null, assigneeAgentId: issueContext.assigneeAgentId ?? null,
          conversationAgentId: issueContext.conversationAgentId ?? null, conversationUserId: issueContext.conversationUserId ?? null } })
      : Promise.resolve(null),
  ]);
  if (summary.status === "rejected") throw summary.reason;
  if (ancestors.status === "rejected") throw ancestors.reason;
  if (pinnedSkillTestRead.status === "rejected") throw pinnedSkillTestRead.reason;
  if (wakeComments.status === "rejected") throw wakeComments.reason;
  const wakeCommentRows = wakeComments.value;
  const selectedWakeComment = issueRef && wakeCommentId ? wakeCommentRows.find(comment => comment.id === wakeCommentId && comment.issueId === issueRef.id) ?? null : null;
  const wakeCommentContext = selectedWakeComment ? {
    id: selectedWakeComment.id,
    body: selectedWakeComment.deletedAt ? "" : selectedWakeComment.body,
    authorType: selectedWakeComment.authorType,
    authorAgentId: selectedWakeComment.authorAgentId,
    authorUserId: selectedWakeComment.authorUserId,
    presentation: selectedWakeComment.deletedAt ? null : selectedWakeComment.presentation,
    metadata: selectedWakeComment.deletedAt ? null : selectedWakeComment.metadata,
    deletedAt: selectedWakeComment.deletedAt,
    deletedByType: selectedWakeComment.deletedByType,
    deletedByAgentId: selectedWakeComment.deletedByAgentId,
    deletedByUserId: selectedWakeComment.deletedByUserId,
    deletedByRunId: selectedWakeComment.deletedByRunId,
    sourceTrust: selectedWakeComment.sourceTrust,
  } : null;
  const continuationSummary = summary.value;
  const issueAncestors = ancestors.value;
  const pinnedSkillTestContext = pinnedSkillTestRead.value;
  const safeContinuationSummary =
    continuationSummary && !exposeLowTrustRaw
      ? redactQuarantinedBodyForHigherTrust(continuationSummary)
      : continuationSummary;
  const safeWakeCommentContext =
    wakeCommentContext && !exposeLowTrustRaw
      ? sanitizeQuarantinedCommentForHigherTrust(wakeCommentContext)
      : wakeCommentContext;
  if (continuationSummary) {
    context.paperclipContinuationSummary = {
      key: safeContinuationSummary!.key,
      title: safeContinuationSummary!.title,
      body: safeContinuationSummary!.body,
      sourceTrust: safeContinuationSummary!.sourceTrust ?? null,
      updatedAt: safeContinuationSummary!.updatedAt.toISOString(),
    };
  } else {
    delete context.paperclipContinuationSummary;
  }
  if (isSkillTest && !pinnedSkillTestContext) {
    throw new ConfigurationIncompleteFailure("The skill test's saved version is unavailable.", {
      configurationIncomplete: { reason: "skill_unavailable", actionUrl: "/skills" },
    });
  }
  if (pinnedSkillTestContext) {
    context.paperclipSkillTest = {
      ...pinnedSkillTestContext,
      directive:
        "Use this pinned file inventory as the exact skill revision under test, regardless of synced runtime skills.",
    };
  } else {
    delete context.paperclipSkillTest;
  }
  const { executionContinuation, paperclipWakePayload } = unwrapSettled(continuationAndWakeResult)!;
  context.executionContinuation = executionContinuation;
  const liveVoiceGuidance = unwrapSettled(liveVoiceGuidanceResult);
  const conversationOwnerPreference = unwrapSettled(conversationOwnerPreferenceResult);
  const chatCompany = unwrapSettled(chatCompanyResult);
  const welcome = unwrapSettled(welcomeResult);
  const responsibilityBarGuidance = unwrapSettled(responsibilityBarGuidanceResult);
  const automationConversationGuidance = unwrapSettled(automationConversationGuidanceResult);
  const responsibilityStatusUpdateGuidance = unwrapSettled(responsibilityStatusUpdateGuidanceResult);
  const responsibilityDashboardGuidance = unwrapSettled(responsibilityDashboardGuidanceResult);
  const responsibilityStatusReminder = unwrapSettled(responsibilityStatusReminderResult);
  const responsibilityStandardsGuidance = unwrapSettled(responsibilityStandardsGuidanceResult);
  const conversationConfirmations = unwrapSettled(conversationConfirmationsResult);
  const taskPlan = unwrapSettled(taskPlanResult);
  const standingChecks = unwrapSettled(standingChecksResult);
  // Only a successful empty read (null) clears prior advice. Omit a failed read from both openings.
  const heldElsewhere = heldElsewhereResult.status === "fulfilled" ? heldElsewhereResult.value : undefined;
  if (heldElsewhereResult.status === "rejected") logger.warn({ runId: run.id, err: heldElsewhereResult.reason }, "The tasks other runs hold could not be read; the prompt leaves them out");
  // A link that cannot be read never holds up the person's own task: the prompt leaves it out.
  const primaryAgentLinkGuidance = primaryAgentLinkGuidanceResult.status === "fulfilled" ? primaryAgentLinkGuidanceResult.value : null;
  if (primaryAgentLinkGuidanceResult.status === "rejected") logger.warn({ runId: run.id }, "The person's primary agent links could not be read; the prompt leaves them out");
  const issueRedactionValues = unwrapSettled(issueRedactionValuesResult);
  if (!paperclipWakePayload) delete context[PAPERCLIP_WAKE_PAYLOAD_KEY];
  else context[PAPERCLIP_WAKE_PAYLOAD_KEY] = agent.adapterType === "paperclip_runner" && heldElsewhere !== undefined
    ? { ...paperclipWakePayload, tasksHeldByOtherRuns: heldElsewhere } : paperclipWakePayload;
  const safeWakeComments = (paperclipWakePayload?.comments ?? []).flatMap(
    (comment) =>
      typeof comment.id === "string" && typeof comment.body === "string"
        ? [
            {
              id: comment.id,
              body: fastResponseHistoryBody({ body: comment.body, origin: typeof comment.origin === "string" ? comment.origin : null }),
              attachments: Array.isArray(comment.attachments)
                ? comment.attachments.flatMap((attachment) => {
                    const descriptor = parseObject(attachment);
                    const id = readNonEmptyString(descriptor.id);
                    const filename = readNonEmptyString(
                      descriptor.filename,
                    );
                    const contentType = readNonEmptyString(
                      descriptor.contentType,
                    );
                    const contentPath = readNonEmptyString(
                      descriptor.contentPath,
                    );
                    const byteSize = descriptor.byteSize;
                    return id &&
                      filename &&
                      contentType &&
                      contentPath &&
                      typeof byteSize === "number"
                      ? [
                          {
                            id,
                            filename,
                            contentType,
                            byteSize,
                            contentPath,
                          },
                        ]
                      : [];
                  })
                : [],
            },
          ]
        : [],
  );
  for (const comment of paperclipWakePayload?.comments ?? []) {
    const body = providerExcerpts.get(comment)?.get("body");
    const copy = safeWakeComments.find(row => row.id === comment.id);
    if (copy && body) bindProviderField(providerExcerpts, copy, "body", body);
  }
  if (safeWakeCommentContext) {
    const source = safeWakeCommentContext.body;
    bindProviderField(providerExcerpts, safeWakeCommentContext, "body", mask => mask(source));
  }
  // Always replace caller-supplied context with the immutable, company-scoped
  // conversation snapshot. It belongs only to the endpoint's assigned agent.
  context.paperclipTaskCommunicationGuidance =
    issueContext?.chatAssignedAgentId === agent.id
      ? issueContext.chatCommunicationGuidance
      : null;
  // Use the standing chat owner's saved preferences, never worker text.
  // Recovery retains the admitted choices instead of silently changing its prompt.
  const coordinatorWorkspace = agent.adapterType === "paperclip_runner" && isConversation(issueContext)
    && issueContext?.conversationUserId
    ? input.policy.recovering
      ? context.paperclipCoordinatorWorkspaceEnabled === true
      : conversationOwnerPreference?.coordinatorWorkspaceEnabled === true
    : false;
  context.paperclipCoordinatorWorkspaceEnabled = Boolean(coordinatorWorkspace);
  const savedPersonTimeZone = input.policy.recovering
    ? readNonEmptyString(context.paperclipConversationTimeZone)
    : conversationOwnerPreference?.timeZone ?? null;
  const personTimeZone = isConversation(issueContext) && issueContext?.conversationUserId
    && savedPersonTimeZone && isValidIanaTimeZone(savedPersonTimeZone)
    ? savedPersonTimeZone
    : null;
  if (personTimeZone) context.paperclipConversationTimeZone = personTimeZone;
  else delete context.paperclipConversationTimeZone;
  const isNativeReview = readNativeReviewAssignmentContext(context) !== null;
  const isMuseRuntime =
    heartbeatExternalProvider({
      run: {
        runtimeMode: run.runtimeMode ?? null,
        runnerProfileJson: run.runnerProfileJson,
      },
      agent: {
        adapterType: agent.adapterType,
        adapterConfig: agent.adapterConfig,
      },
    }) === "muse";
  // Ours: the deployment switch (run-paperclip-script-switch.ts) is the outer gate of upstream's Code Mode setting.
  const codeModeOn = runPaperclipScriptEnabled() && experimentalInstanceSettings.enableCodeMode === true;
  const codeModeToolAvailable =
    codeModeOn &&
    agent.adapterType === "paperclip_runner" &&
    !isMuseRuntime &&
    !isNativeReview;
  const taskMarkdownInput = {
    companyPrefix: chatCompany?.issuePrefix,
    coordinatorWorkspace: Boolean(coordinatorWorkspace),
    personTimeZone,
    conferenceRoomEnabled: experimentalInstanceSettings.enableConferenceRoomChat === true,
    statusCardsEnabled: experimentalInstanceSettings.enableStatusCards === true,
    responsibilitiesEnabled: experimentalInstanceSettings.enableResponsibilities === true,
    codeModeEnabled: codeModeOn,
    codeModeToolAvailable,
    // Work a routine created, the onboarding task, bar and automation conversations and status update requests are never offered as routines.
    routineSuggestionsEnabled: experimentalInstanceSettings.enableResponsibilities === true
      && issueContext?.originKind !== "routine_execution"
      && issueContext?.originKind !== ONBOARDING_FIRST_TASK_ORIGIN_KIND
      && issueContext?.originKind !== RESPONSIBILITY_BAR_ORIGIN_KIND
      && issueContext?.originKind !== AUTOMATION_CONVERSATION_ORIGIN_KIND
      && issueContext?.originKind !== RESPONSIBILITY_STATUS_UPDATE_ORIGIN_KIND
      && issueContext?.originKind !== RESPONSIBILITY_DASHBOARD_ORIGIN_KIND,
    // The bar conversation's instructions, rebuilt from the responsibility each wake.
    responsibilityBarGuidance,
    // The automation conversation's instructions, rebuilt from the task being automated each wake.
    automationConversationGuidance,
    // The person's links to their primary agents in other companies, rebuilt from the link rows each wake.
    primaryAgentLinkGuidance,
    // A status update request's instructions, rebuilt from the responsibility each wake.
    responsibilityStatusUpdateGuidance,
    // The dashboard conversation's instructions, rebuilt from the person's dashboard each wake; they differ by mode.
    responsibilityDashboardGuidance,
    // On other work under a responsibility this agent reports on: a short reminder to refresh its status.
    responsibilityStatusReminder,
    responsibilityStandardsGuidance,
    conversationConfirmations,
    onboardingChat,
    onboardingStartingPoint: welcome?.startingPoint,
    interviewLookup: welcome?.workLookup,
    onboardingGreeting: context.wakeReason === "onboarding_chat_greeting",
    issue: issueRef
      ? {
          id: issueRef.id,
          identifier: issueRef.identifier,
          title: issueRef.title,
          titleNeedsGeneration: issueContext?.titleNeedsGeneration,
          workMode: issueRef.workMode,
          visibility: issueContext?.visibility,
          originKind: issueContext?.originKind,
          conversationAgentId: issueContext?.conversationAgentId,
          executionPolicy: issueContext?.executionPolicy,
          description: issueRef.description,
        }
      : null,
    ancestors: issueAncestors,
    wakeComment: safeWakeCommentContext,
    ...(parkedWithheld.includes(String(safeWakeCommentContext?.id)) ? { wakeComment: null } : {}),
    wakeComments: safeWakeComments,
    attachmentOmissions: paperclipWakePayload?.attachmentOmissions,
    addressedInteraction: paperclipWakePayload?.addressedInteraction ?? null,
    externalChatProvider: paperclipWakePayload?.externalChatProvider,
    slackCommand: issueContext?.chatAssignedAgentId === agent.id
      ? issueContext.chatSlackCommand
      : null,
    nativeRunner: agent.adapterType === "paperclip_runner",
    interaction: {
      kind: readNonEmptyString(context.interactionKind),
      status: readNonEmptyString(context.interactionStatus),
    },
    planReview: paperclipWakePayload?.planReviewContext?.interaction
      ? {
          status: paperclipWakePayload.planReviewContext.interaction.status,
          reason: paperclipWakePayload.planReviewContext.interaction.result?.reason,
        }
      : null,
    acceptedPlanContinuation:
      readNonEmptyString(context.workspaceRefreshReason) ===
        "accepted_plan_confirmation" &&
      Object.keys(parseObject(context.acceptedPlanWakeRouting)).length ===
        0,
    acceptedPlan: acceptedPlan(),
  };
  // Unlike the frozen initial communication preferences, live-call context
  // must also reach resumed turns. Rebuild it from server records each wake.
  const liveVoiceTaskPrefix = liveVoiceGuidance ? `${liveVoiceGuidance}\n\n` : "";
  context.paperclipResponsibilitiesEnabled = experimentalInstanceSettings.enableResponsibilities === true;
  context.paperclipCodeModeEnabled = codeModeOn;
  context.paperclipInteractiveDecisionViewsEnabled = experimentalInstanceSettings.enableInteractiveDecisionViews === true;
  const assignmentPrefix = liveVoiceTaskPrefix;
  // Experimental standing checks (enableResponsibilities): a timer wake with
  // no task carries the agent's active standing checks, rebuilt each wake.
  // Keep other tasks in the shared-connection read record even when their notice travels in compact events.
  const sectionsBeyondTask = promptSectionsBeyondTask({ ...taskMarkdownInput, taskPlan, tasksHeldByOtherRuns: heldElsewhere, standingChecks,
    liveVoiceGuidance });
  if (sectionsBeyondTask.length > 0) context[PROMPT_SECTIONS_BEYOND_TASK_KEY] = sectionsBeyondTask;
  else delete context[PROMPT_SECTIONS_BEYOND_TASK_KEY];
  // A wake with no task builds no task markdown; never let that read as "null".
  const compactPlanBody = !exposeLowTrustRaw && isLowTrustQuarantined(taskPlan?.sourceTrust);
  const markdown = (options: { includeDescription?: boolean; includeWakeComments?: boolean; includePlanBody?: boolean }
    & Partial<Pick<Parameters<typeof buildPaperclipTaskMarkdown>[0], "wakeComment" | "wakeComments" | "attachmentOmissions">>,
    otherTasks = heldElsewhere) =>
    assignmentPrefix
      + [buildPaperclipTaskMarkdown({ ...taskMarkdownInput, taskPlan, ...options }), otherTasks, standingChecks].filter(Boolean).join("\n\n")
      + chatCompletionInstruction(context);
  let taskMarkdown = markdown({});
  let taskMarkdownAssignment = markdown({ includeWakeComments: false });
  const taskMarkdownCompact = markdown({ includeDescription: false, includePlanBody: compactPlanBody });
  const taskMarkdownAssignmentCompact = markdown({ includeDescription: false, includePlanBody: compactPlanBody, includeWakeComments: false });
  // Comments and other live runs are per-wake events, not changes to the assignment. Keep both in the full opening.
  const taskBriefSha256 = taskMarkdownAssignment
    ? createHash("sha256").update(markdown({ includeWakeComments: false, wakeComment: null, wakeComments: [], attachmentOmissions: [] }, null)).digest("hex")
    : null;
  if (issueRef) {
    context.paperclipIssue = {
      id: issueRef.id,
      identifier: issueRef.identifier,
      title: issueRef.title,
      description: isConversation(issueContext) ? null : issueRef.description,
      workMode: issueRef.workMode,
    };
  } else {
    delete context.paperclipIssue;
  }
  if (wakeCommentContext) {
    context.paperclipWakeComment = safeWakeCommentContext;
  } else {
    delete context.paperclipWakeComment;
  }
  if (parkedWithheld.includes(String(safeWakeCommentContext?.id))) delete context.paperclipWakeComment;
  if (taskMarkdown) {
    context.paperclipTaskMarkdown = taskMarkdown;
  } else {
    delete context.paperclipTaskMarkdown;
  }
  if (taskMarkdownAssignment) {
    context.paperclipTaskMarkdownAssignment = taskMarkdownAssignment;
  } else {
    delete context.paperclipTaskMarkdownAssignment;
  }
  if (taskBriefSha256) context.paperclipTaskBriefSha256 = taskBriefSha256;
  else delete context.paperclipTaskBriefSha256;
  if (taskMarkdownCompact && taskMarkdownCompact !== taskMarkdown) {
    context.paperclipTaskMarkdownCompact = taskMarkdownCompact;
  } else {
    delete context.paperclipTaskMarkdownCompact;
  }
  if (taskMarkdownAssignmentCompact && taskMarkdownAssignmentCompact !== taskMarkdownAssignment) {
    context.paperclipTaskMarkdownAssignmentCompact = taskMarkdownAssignmentCompact;
  } else {
    delete context.paperclipTaskMarkdownAssignmentCompact;
  }
  context.paperclipTaskCommunicationGuidance = [context.paperclipTaskCommunicationGuidance, FAST_RESPONSE_AGENT_GUIDANCE].filter(Boolean).join("\n\n");
  if (issueRef) {
    // Ours: one longest-first pass over the union of the issue's values read above (in the same wave as the other reads)
    // and both registries of the issue's runs and this run, read strictly (provider-input-redaction.ts). The full wake
    // comment is the copy a Pi chat receives whole when its preview was clipped, so it takes the same mask as the
    // preview; an unreadable registry fails the preparation rather than sending an unmasked copy.
    await maskProviderContext(db, { companyId: agent.companyId, issueId: issueRef.id, runId: input.run.id,
      extraValues: issueRedactionValues, providerExcerpts }, context);
  }
  if (issueRef) {
    const digest = (value: string | null | undefined) =>
      value?.trim()
        ? createHash("sha256")
            .update(value.trim().replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, ""))
            .digest("hex")
        : null;
    const redactedIssue = parseObject(context.paperclipIssue);
    context.paperclipTurnContext = {
      version: 1,
      assignment: {
        owner: "task_markdown",
        description: {
          id: issueRef.id,
          revision: digest(readNonEmptyString(redactedIssue.description)),
        },
      },
      events: {
        owner: "wake_prompt",
        comments: safeWakeComments.map((comment) => ({
          id: comment.id,
          revision: digest(comment.body),
        })),
      },
    } satisfies PaperclipTurnContext;
  } else {
    delete context.paperclipTurnContext;
  }
  const pinnedSkillTest = pinnedSkillTestContext
    ? { key: pinnedSkillTestContext.skillKey, versionId: pinnedSkillTestContext.skillVersionId } : null;
  // A comment preview is also embedded inside fenced markdown, not just at a string edge. Rebuild from the
  // same rows, without fetching a later edit or losing a workspace note appended during environment selection.
  const variants = {
    paperclipTaskMarkdown: {},
    paperclipTaskMarkdownCompact: { includeDescription: false, includePlanBody: compactPlanBody },
    paperclipTaskMarkdownAssignment: { includeWakeComments: false },
    paperclipTaskMarkdownAssignmentCompact: { includeDescription: false, includePlanBody: compactPlanBody, includeWakeComments: false },
  };
  const rendered = Object.entries(variants).map(([key, options]) => ({ key, options, before: context[key] }));
  const refreshMarkdown = (mask: <T>(value: T) => T) => {
    if (!paperclipWakePayload || (!safeWakeComments.length && !paperclipWakePayload.addressedInteraction)) return;
    taskMarkdownInput.wakeComments = mask(safeWakeComments);
    taskMarkdownInput.addressedInteraction = mask(paperclipWakePayload.addressedInteraction);
    rendered.forEach(({ key, before, options }) => {
      const current = context[key];
      if (typeof before !== "string" || typeof current !== "string") return;
      const prefix = before.trimEnd();
      if (!current.startsWith(prefix)) throw new Error("provider_input_markdown_changed");
      const updated = markdown(options);
      context[key] = updated.trimEnd() + current.slice(prefix.length);
    });
  };
  // A replacement can grow as well as shrink. Derive completeness from the projected fields,
  // preserving omissions caused by row and attachment budgets rather than by text limits.
  const refreshCompleteness = (value: unknown) => {
    const wake = value as typeof paperclipWakePayload;
    if (!wake) return;
    const updateReview = (review: Pick<NonNullable<typeof wake.planReviewContext>, "totals" | "threads" | "truncated">) => {
      review.truncated = review.totals.omittedThreadCount > 0 || review.totals.omittedCommentCount > 0 || review.threads.some(thread =>
        thread.selectedTextTruncated || thread.prefixTextTruncated || thread.suffixTextTruncated || thread.commentsTruncated ||
        thread.comments.some(comment => comment.bodyTruncated));
    };
    if (wake.planReviewContext) updateReview(wake.planReviewContext);
    const review = wake.documentReviewContext;
    if (review) {
      review.documents.forEach(updateReview);
      review.truncated = review.documents.some(document => document.truncated);
    }
    const window = wake.commentWindow;
    wake.truncated = window.missingCount > 0 || window.cutCount > 0 || window.cutAttachmentCount > 0 ||
      wake.comments.some(comment => comment.bodyTruncated === true) || wake.issue?.descriptionTruncated === true ||
      wake.planReviewContext?.truncated === true || review?.truncated === true;
    wake.fallbackFetchNeeded = wake.truncated;
  };
  const refreshProviderExcerpts = { sources: providerExcerpts, refreshMarkdown, refreshCompleteness };
  return { continuationSummary, executionContinuation, excludedHistoryIds, paperclipWakePayload, safeWakeComments, refreshProviderExcerpts,
    safeWakeCommentContext: parkedWithheld.includes(String(safeWakeCommentContext?.id)) ? null : safeWakeCommentContext, pinnedSkillTest };
}
