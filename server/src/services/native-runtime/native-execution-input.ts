import type { PaperclipTurnContext } from "@paperclipai/adapter-utils/server-utils";
import { resolvePaperclipRunnerCursorMode, resolvePaperclipRunnerPiThinkingLevel } from "@paperclipai/adapter-utils";
import { createHash } from "node:crypto";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { boundNativeExecutionContinuation, commandEnvelopeBytes, nativeInputRevision, nativeContinuationReadState, nativePromptRefusalRemedies, recordNativePromptRefusalMeasure, shortenNativeHandoffFinals, commandTextBytes, NATIVE_HANDOFF_CUT_NOTE_RESERVE_BYTES, NATIVE_TURN_COMMAND_MAX_BYTES, NATIVE_TURN_KNOWN_MAX_BYTES, NativeTurnPromptExceedsCommandBoundError, type NativeContinuationReadState, type NativeContinuationCoverage, type NativePromptRefusalCause, type NativeInputRevision } from "./native-turn-budget.js";
import { runnerApiOperation } from "./runner-api-catalog.js";
import { buildNativeContinuationPrompt } from "./native-continuation.js";
import { decideNativeContinuation, resolveSessionContinuity } from "./continued-session.js";
import {
  caseExecutionMarkdown,
  caseProjectionBootstrapPrefix,
  caseWakeWithInstructionReference,
  projectCaseContinuation,
  readCaseProjectionMarker,
  type CaseExecutionContext,
} from "../case-context.js";
import type {
  NativeExecutionInput,
  NativeAcpxAgent,
  NativeAcpxPermissionMode,
  NativeCodexApprovalPolicy,
  NativeExecutionInputV5,
  NativeExecutionInputV6,
  NativeExecutionInputV8,
  NativeExecutionInputV9,
  NativeExecutionInputV10,
  MuseBindingSnapshot,
  DotBindingSnapshot,
  NativeExecutionInputV7,
  NativeCompletionSource,
  NativeInteractionResponseEnvelope,
  NativeOpenCodePermissionMode,
  NativePlanningContext,
  NativeRuntimeContextSnapshot,
  StrictCompletionContractInput,
} from "../../vendor/paperclip-runner/index.js";
import {
  parseNativeExecutionInput, buildNativeModelEnvelope,
  canonicalNativeRuntimeContextDigest, PAPERCLIP_EXECUTION_FINISH_INSTRUCTION, PAPERCLIP_CONVERSATION_REPLY_INSTRUCTION,
  resolveQualifiedAcpxProfile,
} from "../../vendor/paperclip-runner/index.js";
import {
  isPaperclipExternalChatContractTurn,
  isPaperclipExternalChatQuestionResponseTurn,
  normalizePaperclipWakePayload,
  selectPaperclipPromptSections,
} from "@paperclipai/adapter-utils/server-utils";

const NATIVE_GITHUB_ATTACHMENT_RECOVERY_GUIDANCE = [
  "## GitHub attachment recovery navigation",
  "Paperclip owns recovery navigation for unavailable GitHub attachments. It may append an authenticated task link after an accepted response, only when the current source remains authorized and a safe configured Board URL is available. The model does not select or authorize that link.",
  "A task URL missing from your prompt or tool results is not evidence that no task link can be provided; do not claim that a link is unavailable merely because you cannot see its URL. Do not invent a URL or promise that a link will appear. Briefly explain the unavailable input and ask the user to attach it directly to this Paperclip task or paste the needed text. Never infer the file's contents or substitute an older file.",
].join("\n");

/** Closed constructor: callers cannot spread legacy context or environment data. */
export interface BuildNativeExecutionInput {
  companyId: string;
  runId: string;
  issue: {
    id: string;
    identifier: string | null;
    title: string;
    description: string | null;
    workMode: string;
    conversationAgentId?: string | null;
  };
  taskPrompt: string;
  initialCommunicationGuidance?: string | null;
  /** Bounded, redacted background restored only after a fresh provider bootstrap. */
  freshSessionHandoff?: string | null;
  /**
   * The already-sanitized Paperclip wake envelope for this run. Native drivers
   * receive a closed execution input rather than the legacy adapter context,
   * so the constructor must deliberately project the same bounded wake delta
   * that legacy adapters place in their provider prompt.
   */
  wakePayload?: unknown;
  /** Only paperclip_runner opts into its journal-byte admission contract. */
  boundCommandBytes?: boolean;
  /** Canonical source identity, before review/other provider prompt projection. */
  inputRevision?: NativeInputRevision;
  continuationReadState?: NativeContinuationReadState;
  /** Provider generation selected for resume; never part of the model schema. */
  continuationProviderSessionId?: string | null;
  /** Full-render cuts only: delta turns must retain their unbounded delivery baseline. */
  onContinuationBudgeted?: (continuation: ExecutionContinuationEnvelope) => void;
  /** Additive source ownership emitted by the server task/wake builders. */
  turnContext?: unknown;
  /** Skill keys selected from the admitted, manager-authored GitHub configuration. */
  githubInstructionSkillKeys?: readonly string[];
  resumedSession?: boolean;
  sessionContinuity?: unknown;
  previousTurn?: {
    runId: string;
    task: { title: string; description: string | null };
    githubReviewConfigurationKeys?: string[];
    nativeExecutionInput?: {
      binding: { companyId: string; runId: string; issueId: string; agentId: string };
      session: { normalizedSessionId: string | null };
      task: { prompt: string };
      continuationPrompt?: string | null;
    };
  } | null;
  /** Fresh, authorized and redacted database context from task preparation. */
  caseContext?: CaseExecutionContext | null;
  conversationMode?: boolean;
  agentId: string;
  agentKeyId?: string;
  workspace: {
    id: string;
    cwd: string;
    repoUrl: string | null;
    repoRef: string | null;
    branchName: string | null;
  };
  normalizedSessionId: string | null;
  provider?: "cursor_cloud" | "codex" | "opencode" | "pi_rpc" | "claude_managed" | "aws_agentcore" | "acpx" | "openai_dot" | "grok_bot" | "muse";
  museBinding?: MuseBindingSnapshot;
  dotBinding?: DotBindingSnapshot;
  acpxAgent?: NativeAcpxAgent;
  homeMode?: "isolated" | "preconfigured";
  codexApprovalPolicy?: NativeCodexApprovalPolicy;
  codexReasoningEffort?: string;
  codexWebSearch?: "disabled";
  opencodePermissionMode?: NativeOpenCodePermissionMode;
  piRpcThinkingLevel?: "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max";
  acpxPermissionMode?: NativeAcpxPermissionMode;
  acpxSessionMode?: "agent" | "plan" | "ask";
  /**
   * The verified /swarm request (services/antigravity-swarm.ts), set only for a
   * run the signed-in user started with a trusted /swarm. It travels in its own
   * provider field, apart from the rendered task prompt, and is the only text
   * the swarm route sends.
   */
  antigravitySwarmRequest?: string;
  piThinkingLevel?: "off" | "low" | "high" | "max";
  claudeEffort?: "low" | "medium" | "high" | "xhigh" | "max";
  grokEffort?: "minimal" | "low" | "medium" | "high" | "xhigh";
  grokDisableWebSearch?: boolean;
  model?: string | null;
  cursorCloud?: import("../../vendor/paperclip-runner/index.js").NativeCursorCloudConfig;
  managedProfile?: Extract<
    NativeExecutionInputV5["provider"],
    { kind: "claude_managed" }
  >["managedProfile"];
  maxSessionListCostUsd?: number;
  agentCoreProfile?: Extract<
    NativeExecutionInputV5["provider"],
    { kind: "aws_agentcore" }
  >["agentCoreProfile"];
  maxEstimatedSessionCostUsd?: number;
  invocationLimits?: Extract<
    NativeExecutionInputV5["provider"],
    { kind: "aws_agentcore" }
  >["invocationLimits"];
  lifecyclePolicy?: NativeExecutionInputV5["session"]["lifecyclePolicy"];
  executionMode?: "default" | "plan";
  planningContext?: NativePlanningContext | null;
  interactionResponses?: NativeInteractionResponseEnvelope[];
  completionContract: {
    id: string;
    sha256: string;
    schemaVersion: string;
    contract: StrictCompletionContractInput;
    sources?: Array<{ id: string; source: NativeCompletionSource }>;
  };
  runtimeContext: NativeRuntimeContextSnapshot;
}
export function buildNativeExecutionInput(input: BuildNativeExecutionInput & { provider: "muse"; museBinding: MuseBindingSnapshot }): NativeExecutionInputV8;
export function buildNativeExecutionInput(input: BuildNativeExecutionInput & { provider: "openai_dot" | "grok_bot"; dotBinding: DotBindingSnapshot }): NativeExecutionInputV6;
export function buildNativeExecutionInput(input: BuildNativeExecutionInput & { provider?: Exclude<BuildNativeExecutionInput["provider"], "openai_dot" | "grok_bot" | "muse"> }): NativeExecutionInputV5 | NativeExecutionInputV7 | NativeExecutionInputV9 | NativeExecutionInputV10;
export function buildNativeExecutionInput(input: BuildNativeExecutionInput): NativeExecutionInputV5 | NativeExecutionInputV6 | NativeExecutionInputV7 | NativeExecutionInputV8 | NativeExecutionInputV9 | NativeExecutionInputV10;
export function buildNativeExecutionInput(input: BuildNativeExecutionInput): NativeExecutionInputV5 | NativeExecutionInputV6 | NativeExecutionInputV7 | NativeExecutionInputV8 | NativeExecutionInputV9 | NativeExecutionInputV10 {
  try {
    return buildNativeExecutionInputUnchecked(input);
  } catch (error) {
    if (error instanceof NativeTurnPromptExceedsCommandBoundError) {
      const wake = input.wakePayload as { executionContinuation?: ExecutionContinuationEnvelope } | undefined;
      error.inputRevision = input.inputRevision ?? (wake?.executionContinuation?.version === 1
        ? nativeInputRevision(input.issue, wake.executionContinuation.messages) : undefined);
    }
    throw error;
  }
}
function buildNativeExecutionInputUnchecked(input: BuildNativeExecutionInput): NativeExecutionInputV5 | NativeExecutionInputV6 | NativeExecutionInputV7 | NativeExecutionInputV8 | NativeExecutionInputV9 | NativeExecutionInputV10 {
  if (input.issue.workMode !== "standard" && input.issue.workMode !== "planning" && input.issue.workMode !== "ask" && input.issue.workMode !== "skill_test") {
    throw new Error("native_execution_input_invalid: issue work mode must be standard, planning, ask, or skill_test");
  }
  const swarmRequest = input.antigravitySwarmRequest !== undefined && input.provider === "acpx" && input.acpxAgent === "antigravity"
    ? input.antigravitySwarmRequest : undefined;
  const mode = swarmRequest !== undefined ? "swarm" : resolvePaperclipRunnerCursorMode(input.provider, input.acpxAgent, input.acpxSessionMode);
  const piThinkingLevel = resolvePaperclipRunnerPiThinkingLevel(input.provider, input.acpxAgent, input.piThinkingLevel);
  const executionMode = input.executionMode
    ?? (input.issue.workMode === "planning" ? "plan" : "default");
  const acpxProfile = input.provider === "acpx"
    ? resolveQualifiedAcpxProfile(
        input.acpxAgent ?? "codex",
        input.model ?? "",
      )
    : null;
  // Answers are materialized from the authoritative interaction only for this
  // invocation; do not persist a duplicate answer in the durable wake snapshot.
  const wake =
    input.wakePayload &&
    typeof input.wakePayload === "object" &&
    !Array.isArray(input.wakePayload)
      ? (input.wakePayload as Record<string, unknown>)
      : null;
  const question = wake?.externalChatQuestionResponse
    ? input.interactionResponses?.find(
        (response) =>
          response.interactionId === wake.interactionId &&
          response.kind === "ask_user_questions" &&
          response.response.status === "answered",
      )
    : null;
  const answerResult = question?.response.result as
    Record<string, unknown> | undefined;
  // The server supplies only the revalidated answer chain, in source order.
  // Keep prior choices available even when this continuation starts a fresh
  // provider session; never recover them from model prose or a transcript.
  const answerChain = question
    ? input.interactionResponses?.filter((response) =>
        response.kind === "ask_user_questions" &&
        response.response.status === "answered" &&
        typeof (response.response.result as Record<string, unknown> | undefined)
          ?.summaryMarkdown === "string")
    : null;
  const answerSummary =
    answerChain && answerChain.length > 1 &&
    answerChain.at(-1)?.interactionId === question?.interactionId
      ? answerChain.map((response, index) => {
          const label = index === answerChain.length - 1
            ? "Latest answered question" : `Earlier answer ${index + 1}`;
          return `${label}:\n${(response.response.result as Record<string, unknown>).summaryMarkdown}`;
        }).join("\n\n")
      : answerResult?.summaryMarkdown;
  const wakePayload =
    question && typeof answerSummary === "string"
      ? {
          ...wake,
          questionResponse: {
            interactionId: question.interactionId,
            summaryMarkdown: answerSummary,
          },
        }
      : input.wakePayload;
  const bootstrapWakePayload = caseWakeWithInstructionReference(wakePayload, input.caseContext);
  // Build the full bootstrap through the same owner as legacy adapters.
  // Verified native resume selection stays at the existing session boundary.
  const caseMarkdown = caseExecutionMarkdown(input.caseContext ?? null);
  const assignmentPrompt = caseMarkdown && !input.taskPrompt.includes(caseMarkdown)
    ? caseMarkdown + input.taskPrompt : input.taskPrompt;
  const promptSections = (payload: unknown) => selectPaperclipPromptSections({
    paperclipTaskMarkdownAssignment: assignmentPrompt,
    paperclipWake: payload,
    conversationMode: input.conversationMode,
  }, {
    resumedSession: false,
    includeCommunicationGuidance: false,
    nativeWakeReaderAvailable: true,
  });
  const externalChatTurn =
    isPaperclipExternalChatContractTurn(wakePayload) ||
    isPaperclipExternalChatQuestionResponseTurn(wakePayload);
  const configuredGitHubSkillKeys = new Set(input.githubInstructionSkillKeys ?? []);
  const configuredGitHubSkills = externalChatTurn && wake?.externalChatProvider === "github"
    ? input.runtimeContext.skills.filter((skill) => configuredGitHubSkillKeys.has(skill.key))
    : [];
  // Native skill invocation reads task.description. Project only verified skill
  // names here; never restore the first provider message or scan untrusted text.
  const externalChatSkillDescription = configuredGitHubSkills.length > 0
    ? `Configured GitHub instruction skills:\n${configuredGitHubSkills.map((skill) => `/${skill.runtimeName}`).join("\n")}`
    : null;
  const composeTaskPrompt = (payload: unknown) => {
    const { taskContextNote, wakePrompt } = promptSections(payload);
    return caseProjectionBootstrapPrefix(input.caseContext) + [
    wakePrompt,
    // Durable task questions must survive the current provider turn.
    // Keep routing visible before deferred tool discovery; usage belongs in the tool schema.
    "Use Paperclip's request_human_input for durable task questions. Before reporting a human-owned blocker, save the exact question or choices with resolverPolicy:human_only and continuationPolicy:wake_assignee. Cite interaction:<id> from its saved receipt in evidence. Reuse an existing active request; a blocker description alone does not ask the user.",
    externalChatTurn && wake?.externalChatProvider === "github"
      ? NATIVE_GITHUB_ATTACHMENT_RECOVERY_GUIDANCE
      : "",
    taskContextNote,
  ]
    .filter((section) => section.length > 0)
    .join("\n\n");
  };
  const taskPrompt = composeTaskPrompt(bootstrapWakePayload);
  const completionSources = !externalChatTurn && !input.conversationMode && input.taskPrompt.trim()
    ? verifiedCompletionSources(input.turnContext, input.completionContract.sources ?? [])
    : [];
  const previousExecution = input.previousTurn?.nativeExecutionInput;
  const previousCaseProjection = previousExecution && input.previousTurn && input.normalizedSessionId &&
    previousExecution.binding.companyId === input.companyId &&
    previousExecution.binding.agentId === input.agentId &&
    previousExecution.binding.issueId === input.issue.id &&
    previousExecution.binding.runId === input.previousTurn.runId &&
    previousExecution.session.normalizedSessionId === input.normalizedSessionId
      ? readCaseProjectionMarker(previousExecution) : null;
  const workflowCase = input.caseContext && previousCaseProjection
    ? projectCaseContinuation(input.caseContext, previousCaseProjection) : null;
  const continuity = resolveSessionContinuity(input.provider, input.sessionContinuity);
  const piConversation = input.provider === "pi_rpc" && input.conversationMode === true && input.issue.conversationAgentId === input.agentId;
  const continuationDecision = decideNativeContinuation({ ...input, hasSession: input.resumedSession === true && !!input.previousTurn,
    taskChanged: !!input.previousTurn && (input.issue.title !== input.previousTurn.task.title || input.issue.description !== input.previousTurn.task.description),
    wakeReset: input.conversationMode === true, previousRunId: input.previousTurn?.runId });
  const runtimeContext = piConversation ? structuredClone(input.runtimeContext) : input.runtimeContext;
  if (piConversation) {
    runtimeContext.prompt.text = runtimeContext.prompt.text.replace(PAPERCLIP_EXECUTION_FINISH_INSTRUCTION, PAPERCLIP_CONVERSATION_REPLY_INSTRUCTION);
    runtimeContext.prompt.digest = createHash("sha256").update(runtimeContext.prompt.text).digest("hex");
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
  }
  const composeContinuationPrompt = (wakePayload: unknown) => continuationDecision.continue && input.previousTurn ? buildNativeContinuationPrompt({
    wakePayload, promptOnly: continuationDecision.promptOnly, previousRunId: input.previousTurn.runId,
    previousIssue: input.previousTurn.task, previousGitHubReviewConfigurationKeys: input.previousTurn.githubReviewConfigurationKeys,
    allowExternalChat: true, issue: input.issue, caseContext: input.caseContext, workflowCase,
  }) : null;
  const prepared = {
    schema: input.grokEffort !== undefined || input.grokDisableWebSearch !== undefined ? "paperclip.native-execution-input.v10"
      : input.claudeEffort !== undefined ? "paperclip.native-execution-input.v9"
      : input.homeMode === "preconfigured" ? "paperclip.native-execution-input.v7" : "paperclip.native-execution-input.v5",
    ...(input.grokEffort !== undefined || input.grokDisableWebSearch !== undefined || input.claudeEffort !== undefined || input.homeMode === "preconfigured" ? { homeMode: input.homeMode ?? "isolated" } : {}),
    ...((input.initialCommunicationGuidance || input.freshSessionHandoff) ? {
      initialCommunicationGuidance: [input.initialCommunicationGuidance, input.freshSessionHandoff].filter(Boolean).join("\n\n"),
    } : {}),
    ...(continuationDecision.continue && input.previousTurn ? {
      continuationPrompt: composeContinuationPrompt(input.wakePayload),
    } : {}),
    executionMode,
    planningContext: input.planningContext ?? null,
    binding: {
      companyId: input.companyId,
      runId: input.runId,
      issueId: input.issue.id,
      agentId: input.agentId,
      ...(input.agentKeyId ? { agentKeyId: input.agentKeyId } : {}),
      executionWorkspaceId: input.workspace.id,
    },
    task: {
      identifier: input.issue.identifier ?? input.issue.id,
      // The issue title is durable background context and may itself contain an
      // exact-output instruction from the thread's first message. Repeating it
      // as the native turn title can override a newer provider message in small
      // models. Keep the canonical title and description in task.prompt as
      // explicitly labeled background, but give authenticated external-chat
      // turns neutral structured fields.
      title: externalChatTurn ? "External chat follow-up" : input.issue.title,
      description: externalChatTurn ? externalChatSkillDescription : input.issue.description,
      prompt: taskPrompt,
      workMode: input.issue.workMode,
    },
    workspace: {
      cwd: input.workspace.cwd,
      repoUrl: input.workspace.repoUrl,
      repoRef: input.workspace.repoRef,
      branchName: input.workspace.branchName,
    },
    session: {
      normalizedSessionId: input.normalizedSessionId,
      driverKind: input.provider === "cursor_cloud" ? "cursor_cloud_api" : input.provider === "opencode"
        ? "opencode_server"
        : input.provider === "pi_rpc" ? "pi_rpc"
        : input.provider === "claude_managed"
          ? "claude_managed_agents_api"
          : input.provider === "aws_agentcore"
            ? "aws_agentcore_harness_api"
        : input.provider === "acpx"
            ? "acpx_runtime"
            : "codex_app_server",
      protocolVersion: 1,
      lifecyclePolicy: input.lifecyclePolicy ?? { mode: "per_turn", idleTimeoutMs: null },
    },
    provider: input.provider === "cursor_cloud" ? { kind: "cursor_cloud", model: input.model, cursorCloud: input.cursorCloud } : input.provider === "claude_managed"
      ? {
          kind: "claude_managed",
          model: input.model,
          managedProfile: input.managedProfile,
          maxSessionListCostUsd: input.maxSessionListCostUsd,
        }
      : input.provider === "aws_agentcore"
        ? {
            kind: "aws_agentcore",
            model: input.model,
            agentCoreProfile: input.agentCoreProfile,
            maxEstimatedSessionCostUsd: input.maxEstimatedSessionCostUsd,
            invocationLimits: input.invocationLimits,
          }
      : input.provider === "acpx"
      ? {
          kind: "acpx",
          agent: acpxProfile!.agent,
          model: input.model,
          permissionMode: input.acpxPermissionMode ?? "approve-all",
          ...(mode === undefined ? {} : { mode }),
          ...(swarmRequest === undefined ? {} : { swarmRequest }),
          ...(piThinkingLevel === undefined ? {} : { piThinkingLevel }),
          ...(input.claudeEffort === undefined ? {} : { claudeEffort: input.claudeEffort }),
          ...(input.grokEffort === undefined ? {} : { grokEffort: input.grokEffort }),
          ...(input.grokDisableWebSearch === undefined ? {} : { grokDisableWebSearch: input.grokDisableWebSearch }),
          profile: {
            driverKind: acpxProfile!.driverKind,
            protocolVersion: acpxProfile!.protocolVersion,
            acpxVersion: acpxProfile!.acpxVersion,
            agent: acpxProfile!.agent,
            agentProfileVersion: acpxProfile!.agentProfileVersion,
            agentServerPackage: acpxProfile!.agentServerPackage,
            agentServerVersion: acpxProfile!.agentServerVersion,
            agentRuntimePackage: acpxProfile!.agentRuntimePackage,
            agentRuntimeVersion: acpxProfile!.agentRuntimeVersion,
            commandDigest: acpxProfile!.commandDigest,
          },
        }
      : input.provider === "pi_rpc"
        ? { kind: "pi_rpc", model: input.model, ...(piConversation ? { conversationMode: true } : {}),
            sessionContinuity: continuity,
            ...(input.piRpcThinkingLevel === undefined ? {} : { piRpcThinkingLevel: input.piRpcThinkingLevel }) }
      : input.provider === "opencode"
        ? {
            kind: "opencode",
            model: input.model,
            permissionMode: input.opencodePermissionMode ?? "allow",
          }
        : {
            kind: "codex",
            model: input.model ?? null,
            approvalPolicy: input.codexApprovalPolicy ?? "never",
            ...(input.codexReasoningEffort ? { reasoningEffort: input.codexReasoningEffort } : {}),
            ...(input.codexWebSearch ? { webSearch: input.codexWebSearch } : {}),
          },
    completionContract: {
      id: input.completionContract.id,
      sha256: input.completionContract.sha256,
      schemaVersion: input.completionContract.schemaVersion,
      contract: input.completionContract.contract,
    },
    ...(completionSources.length ? { completionSources: {
      promptSha256: createHash("sha256").update(taskPrompt).digest("hex"),
      contractRevision: input.completionContract.contract.revision,
      criteria: completionSources,
    } } : {}),
    interactionResponses: input.interactionResponses ?? [],
    credentialBindings: [],
    runtimeContext,
  };
  const execution = parseNativeExecutionInput(input.provider === "muse" ? { ...prepared,
    schema: "paperclip.native-execution-input.v8", provider: { kind: "muse", model: null, binding: input.museBinding, bridgeRevision: "muse-v1" },
    workspace: { access: "none", cwd: null, repoUrl: null, repoRef: null, branchName: null },
    session: { ...prepared.session, driverKind: "muse_external", lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } }
  } : ["openai_dot", "grok_bot"].includes(input.provider ?? "") ? { ...prepared,
    schema: "paperclip.native-execution-input.v6", provider: { kind: input.provider, model: null, binding: input.dotBinding },
    workspace: { access: "none", cwd: null, repoUrl: null, repoRef: null, branchName: null },
    session: { ...prepared.session, driverKind: input.provider === "grok_bot" ? "grok_bot_mcp" : "openai_dot_mcp", lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } }
  } : prepared) as NativeExecutionInputV5 | NativeExecutionInputV6 | NativeExecutionInputV7 | NativeExecutionInputV8 | NativeExecutionInputV9 | NativeExecutionInputV10;
  if (input.boundCommandBytes) {
    const readState = nativeContinuationReadState(input.continuationReadState, input.resumedSession ? {
      nativeSessionId: input.normalizedSessionId, providerSessionId: input.continuationProviderSessionId ?? null,
    } : null);
    const continuation = wake?.executionContinuation as ExecutionContinuationEnvelope | undefined;
    const usesDelta = input.resumedSession === true && !!execution.continuationPrompt;
    const refusalCause = () => {
      // Source identity comes from the selected road, never a substring in
      // another part's person-authored text. A delta does not send assignment.
      let assignment = input.taskPrompt;
      let description = input.issue.description && assignment.includes(input.issue.description) ? input.issue.description : "";
      let selectedContinuation = continuation, responses = input.interactionResponses;
      if (usesDelta) {
        assignment = "";
        responses = [];
        if (continuationDecision.promptOnly) {
          description = "";
          const ids = new Set(Array.isArray(wake?.commentIds) ? wake.commentIds : []);
          if (continuation) selectedContinuation = { ...continuation, messages: continuation.messages.filter(message => ids.has(message.id)), humanResponses: [] };
        } else {
          const events = JSON.parse(execution.continuationPrompt!) as {
            messages?: ExecutionContinuationEnvelope["messages"]; humanResponses?: ExecutionContinuationEnvelope["humanResponses"];
            taskChanges?: { description?: string | null };
          };
          description = events.taskChanges?.description ?? "";
          if (continuation) selectedContinuation = { ...continuation, messages: events.messages ?? [], humanResponses: events.humanResponses ?? [] };
        }
      }
      return protectedNativePromptCause(description, assignment, selectedContinuation, readState,
        responses, selectedBytes(), JSON.stringify(input.resumedSession ? buildNativeModelEnvelope(execution, { resumedSession: true }) : buildNativeModelEnvelope(execution)));
    };
    const selectedBytes = () => commandEnvelopeBytes(input.resumedSession
      ? buildNativeModelEnvelope(execution, { resumedSession: true }) : buildNativeModelEnvelope(execution))
      + (usesDelta ? 0 : NATIVE_HANDOFF_CUT_NOTE_RESERVE_BYTES);
    const measure = (value: ExecutionContinuationEnvelope) => {
      // A retained session uses only its verified continuation prompt. Its full
      // bootstrap is fallback data, not this turn's rendered/delivered history.
      if (!usesDelta) {
        if (value !== continuation) (value.coverage as NativeContinuationCoverage).nativeSessionId = input.normalizedSessionId ?? undefined;
        execution.task.prompt = composeTaskPrompt({ ...(bootstrapWakePayload as Record<string, unknown>), executionContinuation: value });
        if ("completionSources" in execution && execution.completionSources) execution.completionSources.promptSha256 = createHash("sha256").update(execution.task.prompt).digest("hex");
      }
      if ("continuationPrompt" in execution) execution.continuationPrompt = composeContinuationPrompt({ ...(input.wakePayload as Record<string, unknown>), executionContinuation: value });
      return selectedBytes();
    };
    if (continuation?.version === 1) {
      const bounded = boundNativeExecutionContinuation(continuation, measure, readState, operationId => {
        try { return ["GET", "HEAD"].includes(runnerApiOperation(operationId).method); } catch { return false; }
      }, refusalCause, isNativeWriteOperation);
      // Never replace the saved baseline with a full-snapshot cut on a delta
      // turn: the next delta would resurrect history already in this session.
      if (!usesDelta && bounded !== continuation) input.onContinuationBudgeted?.(bounded);
    } else if (selectedBytes() > NATIVE_TURN_KNOWN_MAX_BYTES) {
      throw new NativeTurnPromptExceedsCommandBoundError(refusalCause());
    }
  }
  return execution;
}


function isNativeWriteOperation(operationId: string): boolean {
  try { return ["POST", "PUT", "PATCH", "DELETE"].includes(runnerApiOperation(operationId).method); } catch { return false; }
}

function protectedNativePromptCause(description: string, assignment: string, continuation?: ExecutionContinuationEnvelope, readState?: NativeContinuationReadState, interactionResponses?: NativeInteractionResponseEnvelope[], totalBytes = Number.POSITIVE_INFINITY, rendered = ""): NativePromptRefusalCause {
  const newest = continuation?.messages.findLast(message => message.authorType === "user" && !message.createdByRunId && !message.deleted);
  const read = new Set(readState?.readCommentIds ?? []), lastRunAt = Date.parse(readState?.lastRunAt ?? "");
  const renderedBuffer = Buffer.from(rendered);
  // Compare the same encoded bytes as commandEnvelopeBytes. Raw UTF-8 is not
  // the saving: a message in the full task prompt is JSON-escaped more times
  // than a prompt-only comment turn. That must not change its source or remedy.
  // Never blame one part unless removing it ALONE leaves room after the cuts.
  const part = (kind: NativePromptRefusalCause["kind"], text: string, unread = false) => {
    const sanitized = text.replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, "");
    const encoded = JSON.stringify(sanitized).slice(1, -1).replace(/</g, "\\u003c").replace(/>/g, "\\u003e");
    // Byte search avoids quadratic near-matches in long repeated person text.
    // The last two forms are the assignment section's copy: there < and > stay
    // literal and control characters are escaped, not removed.
    let saving = 0, encodedBytes = 0, copies = 0;
    if (sanitized.length > 0) for (const value of new Set([JSON.stringify(encoded).slice(1, -1), encoded, sanitized,
      JSON.stringify(sanitized).slice(1, -1), JSON.stringify(text.trim()).slice(1, -1)])) {
      const needle = Buffer.from(value);
      let at = needle.length > 0 ? renderedBuffer.indexOf(needle) : -1;
      if (at < 0) continue;
      // JSON string encoding is additive across these UTF-8 substring boundaries.
      // Count the removed slice's encoded bytes, not the whole envelope twice
      // per candidate (quadratic work on a large unread message set).
      const one = Buffer.byteLength(JSON.stringify(value)) - 2;
      if (saving === 0) saving = one;
      // Only the brief and the assignment are carried more than once, each copy
      // at its own escape depth. Count those for the saved measurement; a
      // message body is rendered once, so do not rescan the turn for each.
      if (kind !== "task_description" && kind !== "protected_input") { encodedBytes = one; copies = 1; break; }
      for (; at >= 0; at = renderedBuffer.indexOf(needle, at + needle.length)) { encodedBytes += one; copies += 1; }
    }
    return { kind, bytes: Buffer.byteLength(text), saving, unread, encodedBytes, copies };
  };
  // Saved beside the cause: the whole turn and the largest located parts.
  const measured = (cause: NativePromptRefusalCause) => Number.isFinite(totalBytes) ? recordNativePromptRefusalMeasure(cause, {
    totalBytes, limitBytes: NATIVE_TURN_KNOWN_MAX_BYTES,
    parts: [...candidates].sort((a, b) => b.encodedBytes - a.encodedBytes).slice(0, 8)
      .map(candidate => ({ kind: candidate.kind, bytes: candidate.bytes, encodedBytes: candidate.encodedBytes, copies: candidate.copies })),
  }) : cause;
  const candidates = [
    part("task_description", description), part("protected_input", description ? assignment.replace(description, "") : assignment),
    ...[...(continuation?.humanResponses ?? []).map(answer => answer.result), ...(interactionResponses ?? []).map(answer => answer.response.result)]
      .map(result => part("human_response", JSON.stringify(result) ?? "null")),
    ...(continuation?.messages.filter(message => message === newest || !read.has(message.id) || continuation.originCommentIds.includes(message.id)
      || !Number.isFinite(lastRunAt) || !Number.isFinite(Date.parse(message.updatedAt)) || Date.parse(message.updatedAt) >= lastRunAt
      || !Number.isFinite(Date.parse(message.createdAt)) || Date.parse(message.createdAt) >= lastRunAt).map(message =>
      part(message === newest ? "newest_message" : !read.has(message.id) ? "unread_message" : "protected_input", message.body, !read.has(message.id))) ?? []),
  ].filter(candidate => candidate.saving > 0).sort((a, b) => b.bytes - a.bytes);
  const single = candidates.find(candidate => totalBytes - candidate.saving <= NATIVE_TURN_KNOWN_MAX_BYTES);
  if (single) return measured({ kind: single.kind, bytes: single.bytes, remedies: nativePromptRefusalRemedies(single.kind) });
  const unread = candidates.filter(candidate => candidate.unread);
  if (unread.length > 1 && totalBytes - unread.reduce((sum, candidate) => sum + candidate.saving, 0) <= NATIVE_TURN_KNOWN_MAX_BYTES)
    return measured({ kind: "unread_messages", bytes: unread.reduce((sum, candidate) => sum + candidate.bytes, 0), count: unread.length, remedies: nativePromptRefusalRemedies("unread_messages") });
  const locatedBytes = candidates.reduce((sum, candidate) => sum + candidate.bytes, 0);
  return measured({ kind: "protected_inputs", bytes: locatedBytes || totalBytes,
    measure: locatedBytes ? "protected_parts" : "envelope_with_reserve", remedies: nativePromptRefusalRemedies("protected_inputs") });
}

/** Match rendered JSON data without depending on PostgreSQL JSONB key order.
 * Used ONLY for locating bytes: output is always the original slice or a fresh
 * render, never this normalized text. Equal lengths preserve slice offsets.
 */
function orderIndependentWakeMatch(text: string): string {
  const sort = (value: unknown): unknown => Array.isArray(value) ? value.map(sort)
    : value && typeof value === "object" ? Object.fromEntries(Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([key, item]) => [key, sort(item)])) : value;
  return text.split("\n").map(line => {
    if (!line.startsWith("{") || !line.endsWith("}")) return line;
    try {
      const normalized = JSON.stringify(sort(JSON.parse(line))).replace(/</g, "\\u003c").replace(/>/g, "\\u003e");
      return normalized.length === line.length ? normalized : line;
    } catch { return line; }
  }).join("\n");
}

/** Existing continuity-break hook calls this only after exact resume failed,
 * before Runner composes the fresh envelope. No unused bootstrap can refuse a delta.
 */
export function budgetNativeFreshFallback(execution: NativeExecutionInput, wakePayload: unknown, readState?: NativeContinuationReadState, caseContext?: CaseExecutionContext,
  composed?: { measure: (prompt: string) => number; retained: boolean }): ExecutionContinuationEnvelope | null {
  // A replacement has retained none of the previous generation's reads.
  if (!composed?.retained) readState = nativeContinuationReadState(readState, null);
  const limit = composed ? NATIVE_TURN_COMMAND_MAX_BYTES : NATIVE_TURN_KNOWN_MAX_BYTES;
  const measure = () => composed ? composed.measure(execution.task.prompt) : commandEnvelopeBytes(buildNativeModelEnvelope(execution));
  const wake = wakePayload && typeof wakePayload === "object" ? wakePayload as Record<string, unknown> : {};
  const continuation = wake.executionContinuation as ExecutionContinuationEnvelope | undefined;
  if (continuation?.version !== 1) {
    if (measure() > limit) throw new NativeTurnPromptExceedsCommandBoundError(
      protectedNativePromptCause(execution.task.description ?? "", execution.task.prompt, undefined, readState, execution.interactionResponses,
        measure(), JSON.stringify(buildNativeModelEnvelope(execution))));
    return null;
  }
  assertNativeFreshFallbackCoverage(execution, continuation);
  const payload = caseWakeWithInstructionReference(wakePayload, caseContext);
  const originalPrompt = execution.task.prompt;
  // The bootstrap leaves a description objective to its assignment section when
  // that section carries the text. Attest from the same prompt so this render
  // finds it; a bootstrap that carried both copies is found by the second try.
  let assignmentMarkdown = originalPrompt;
  const render = (value: ExecutionContinuationEnvelope) => selectPaperclipPromptSections({
    paperclipWake: { ...(payload as Record<string, unknown>), executionContinuation: value },
    paperclipTaskMarkdownAssignment: "Task assignment is already in the full prompt.",
    conversationMode: execution.provider.kind === "pi_rpc" && execution.provider.conversationMode === true,
  }, { resumedSession: false, includeCommunicationGuidance: false, nativeWakeReaderAvailable: true, assignmentMarkdown }).wakePrompt;
  const locate = () => {
    const wake = render(continuation);
    if (!wake) return wake;
    const exact = originalPrompt.indexOf(wake);
    if (!composed && exact >= 0) return wake;
    // A persisted wake can have JSONB key ordering while its admitted prompt
    // still has the original order. Use the same full-block witness as fallback.
    const orderedPrompt = orderIndependentWakeMatch(originalPrompt), orderedWake = orderIndependentWakeMatch(wake);
    const index = orderedPrompt.indexOf(orderedWake);
    return index < 0 || (composed && orderedPrompt.indexOf(orderedWake, index + 1) >= 0)
      ? "" : originalPrompt.slice(index, index + wake.length);
  };
  let originalWake = locate();
  if (!originalWake) { assignmentMarkdown = ""; originalWake = locate(); }
  // An opaque/older bootstrap is still a fresh turn: budget it WHOLE rather
  // than treating a failed substring match as a terminal, causeless refusal.
  const cause = () => protectedNativePromptCause(execution.task.description ?? "", originalWake ? originalPrompt.replace(originalWake, "") : originalPrompt,
    continuation, readState, execution.interactionResponses, measure() + (composed ? 0 : NATIVE_HANDOFF_CUT_NOTE_RESERVE_BYTES),
    JSON.stringify(buildNativeModelEnvelope(execution)));
  const bounded = boundNativeExecutionContinuation(continuation, value => {
    if (value !== continuation) (value.coverage as NativeContinuationCoverage).nativeSessionId = execution.session.normalizedSessionId ?? undefined;
    execution.task.prompt = originalWake && value !== continuation ? originalPrompt.replace(originalWake, () => render(value)) : originalPrompt;
    return measure() + (composed ? 0 : NATIVE_HANDOFF_CUT_NOTE_RESERVE_BYTES);
  }, readState, operationId => { try { return ["GET", "HEAD"].includes(runnerApiOperation(operationId).method); } catch { return false; } }, composed ? undefined : cause,
  composed ? operationId => ["PATCH /api/issues/{id}", "POST /api/issues/{id}/comments", "PUT /api/issues/{id}/documents/{key}"].includes(operationId)
    && isNativeWriteOperation(operationId) : isNativeWriteOperation, limit,
  composed && "completionSources" in execution ? execution.completionSources?.criteria
    .flatMap(({ source }) => source.kind === "comment" ? [source.id] : []) : undefined);
  if ("completionSources" in execution) delete execution.completionSources;
  if ("continuationPrompt" in execution) execution.continuationPrompt = null;
  return bounded;
}

/** Do not forward a fresh bootstrap whose old generation's omissions have no saved bodies. */
export function assertNativeFreshFallbackCoverage(execution: NativeExecutionInput, continuation?: ExecutionContinuationEnvelope | null): void {
  if (continuation?.version !== 1) return;
  const omitted = (continuation.coverage as NativeContinuationCoverage).omitted ?? [];
  if (omitted.some(message => !continuation.messages.some(candidate => candidate.id === message.id && candidate.updatedAt === message.updatedAt))) {
    throw new NativeTurnPromptExceedsCommandBoundError({ kind: "protected_inputs", bytes: commandEnvelopeBytes(buildNativeModelEnvelope(execution)),
      measure: "envelope_with_reserve", remedies: nativePromptRefusalRemedies("protected_inputs") });
  }
}

/** Run the existing budgeter on the owned full-history part of an oversized command. */
export function fitComposedNativeTurn(payload: Record<string, unknown>, measure: (candidate: Record<string, unknown>) => number, input: {
  execution: NativeExecutionInput; wakePayload: unknown; readState?: NativeContinuationReadState;
  caseContext?: CaseExecutionContext; handoff: string; attachmentPrompt: string; queuedInput: string | null; resumed: boolean;
}): Record<string, unknown> | undefined {
  const { execution, handoff, resumed } = input;
  if (typeof payload.text !== "string") return;
  const base = resumed ? buildNativeModelEnvelope(execution, { resumedSession: true }) : buildNativeModelEnvelope(execution);
  if (!("task" in base) || !base.task.prompt.endsWith(execution.task.prompt)) return;
  const prefix = execution.provider.kind === "codex" ? payload.text.match(/^\$[a-zA-Z0-9_-]+(?: \$[a-zA-Z0-9_-]+)*\n\n/)?.[0] ?? "" : "";
  let envelope: typeof base;
  const raw = payload.text.slice(prefix.length);
  try { envelope = JSON.parse(raw); } catch { return; }
  const addition = [input.attachmentPrompt, input.queuedInput].filter(Boolean).join("\n\n");
  const guidance = base.task.prompt.slice(0, base.task.prompt.length - execution.task.prompt.length);
  const compose = (history: string, prompt: string) => `${history ? `${history}\n\n` : ""}${guidance}${prompt}${addition ? `\n\n${addition}` : ""}`;
  if (envelope?.schema !== base.schema || envelope.task?.identifier !== base.task.identifier || envelope.task?.title !== base.task.title ||
    envelope.task?.prompt !== compose(handoff, execution.task.prompt) || JSON.stringify(envelope) !== raw) return;
  const candidate = (history: string, prompt: string) => ({ ...payload,
    text: prefix + JSON.stringify({ ...envelope, task: { ...envelope.task, prompt: compose(history, prompt) } }) });
  const max = NATIVE_TURN_COMMAND_MAX_BYTES;
  const wake = normalizePaperclipWakePayload(input.wakePayload);
  const fitWake = (history: string) => {
    if (wake?.executionContinuation?.issueId !== execution.binding.issueId || wake.executionContinuation.companyId !== execution.binding.companyId) return;
    const copy = { ...execution, task: { ...execution.task } };
    try {
      budgetNativeFreshFallback(copy, input.wakePayload, input.readState, input.caseContext, {
        measure: prompt => measure(candidate(history, prompt)), retained: resumed,
      });
    } catch (error) {
      if (error instanceof NativeTurnPromptExceedsCommandBoundError) return; // The unchanged guard saves measured whole-command refusal.
      throw error;
    }
    return candidate(history, copy.task.prompt);
  };
  const recoverable = fitWake(handoff);
  if (recoverable || !handoff) return recoverable;
  const reducedHandoff = shortenNativeHandoffFinals(handoff, execution.binding.issueId,
    history => measure(candidate(history, execution.task.prompt)) <= max);
  if (reducedHandoff === handoff) return;
  const reduced = candidate(reducedHandoff, execution.task.prompt);
  return measure(reduced) <= max ? reduced : fitWake(reducedHandoff);
}

/** Verify source identities and revisions, never guess provenance from requirement text. */
function verifiedCompletionSources(
  value: unknown,
  sources: Array<{ id: string; source: NativeCompletionSource }>,
): Array<{ id: string; source: NativeCompletionSource }> {
  if (!value || typeof value !== "object" || Array.isArray(value)) return [];
  const context = value as Partial<PaperclipTurnContext>;
  if (context.version !== 1) return [];
  return sources.filter(({ source }) => {
    if (source.kind === "description") {
      return context.assignment?.owner === "task_markdown" && context.assignment.description?.id === source.id && context.assignment.description.revision === source.revision;
    }
    return context.events?.owner === "wake_prompt" && Array.isArray(context.events.comments) && context.events.comments.some((comment) => comment.id === source.id && comment.revision === source.revision);
  });
}
