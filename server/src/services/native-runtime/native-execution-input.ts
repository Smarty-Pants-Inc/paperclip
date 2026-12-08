import type { PaperclipTurnContext } from "@paperclipai/adapter-utils/server-utils";
import { resolvePaperclipRunnerCursorMode, resolvePaperclipRunnerPiThinkingLevel } from "@paperclipai/adapter-utils";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { boundNativeExecutionContinuation, commandEnvelopeBytes, nativePromptRefusalRemedies, NATIVE_TURN_COMMAND_MAX_BYTES, NativeTurnPromptExceedsCommandBoundError, shortenNativeHandoffReplies, type NativeContinuationReadState, type NativeContinuationCoverage, type NativePromptRefusalCause } from "./native-turn-budget.js";
import { runnerApiOperation } from "./runner-api-catalog.js";
import { buildNativeContinuationPrompt } from "./native-continuation.js";
import { decideNativeContinuation } from "./continued-session.js";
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
  /** Additive source ownership emitted by the server task/wake builders. */
  turnContext?: unknown;
  /** Skill keys selected from the admitted, manager-authored GitHub configuration. */
  githubInstructionSkillKeys?: readonly string[];
  resumedSession?: boolean;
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
    NATIVE_HUMAN_INPUT_GUIDANCE,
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
  const piConversation = input.provider === "pi_rpc" && input.conversationMode === true && input.issue.conversationAgentId === input.agentId;
  const continuationDecision = decideNativeContinuation({ hasSession: input.resumedSession === true && !!input.previousTurn,
    wakeReset: input.conversationMode === true });
  const runtimeContext = piConversation ? structuredClone(input.runtimeContext) : input.runtimeContext;
  if (piConversation) {
    runtimeContext.prompt.text = runtimeContext.prompt.text.replace(PAPERCLIP_EXECUTION_FINISH_INSTRUCTION, PAPERCLIP_CONVERSATION_REPLY_INSTRUCTION);
    runtimeContext.prompt.digest = createHash("sha256").update(runtimeContext.prompt.text).digest("hex");
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
  }
  const composeContinuationPrompt = (wakePayload: unknown) => continuationDecision.continue && input.previousTurn ? buildNativeContinuationPrompt({
    wakePayload, previousRunId: input.previousTurn.runId,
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
            sessionContinuity: "paperclip",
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
  return execution;
}


function isNativeWriteOperation(operationId: string): boolean {
  try { return ["POST", "PUT", "PATCH", "DELETE"].includes(runnerApiOperation(operationId).method); } catch { return false; }
}

const NATIVE_HUMAN_INPUT_GUIDANCE = "Use Paperclip's request_human_input for durable task questions. Before reporting a human-owned blocker, save the exact question or choices with resolverPolicy:human_only and continuationPolicy:wake_assignee. Cite interaction:<id> from its saved receipt in evidence. Reuse an existing active request; a blocker description alone does not ask the user.";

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

/** Do not forward a fresh bootstrap whose old generation's omissions have no saved bodies. */
export function assertNativeFreshFallbackCoverage(execution: NativeExecutionInput, continuation?: ExecutionContinuationEnvelope | null): void {
  if (continuation?.version !== 1) return;
  const omitted = (continuation.coverage as NativeContinuationCoverage).omitted ?? [];
  if (omitted.some(message => !continuation.messages.some(candidate => candidate.id === message.id && candidate.updatedAt === message.updatedAt))) {
    throw new NativeTurnPromptExceedsCommandBoundError({ kind: "protected_inputs", bytes: commandEnvelopeBytes(buildNativeModelEnvelope(execution)),
      measure: "envelope_with_reserve", remedies: nativePromptRefusalRemedies("protected_inputs") });
  }
}

type RefusalSource = { kind: NativePromptRefusalCause["kind"]; body: string; unread?: boolean };
type RefusalPart = Omit<RefusalSource, "body"> & { bytes: number; encodedBytes: number; copies: number };
const escape = (value: string) => JSON.stringify(value).slice(1, -1);
const refusalPart = ({ kind, body, unread }: RefusalSource, encoded: string): RefusalPart => ({
  kind, unread, bytes: Buffer.byteLength(body), encodedBytes: Buffer.byteLength(escape(encoded)), copies: 1,
});

function messageRefusalSources(messages: ExecutionContinuationEnvelope["messages"], readState?: NativeContinuationReadState): RefusalSource[] {
  const people = messages.filter(message => message.authorType === "user" && !message.createdByRunId && !message.deleted);
  const read = new Set(readState?.readCommentIds);
  const newest = people.at(-1);
  return people.filter(message => message === newest || !read.has(message.id)).map(message => ({
    kind: message === newest ? "newest_message" : "unread_message", body: message.body, unread: !read.has(message.id),
  }));
}

/** Locate the constructor's assignment suffix, not the surrounding wake or turn additions. */
function requiredAssignmentPart(execution: NativeExecutionInput, text: string, wake: string): RefusalPart | undefined {
  const prompt = execution.task.prompt;
  const wakeStart = wake ? prompt.indexOf(wake) : -1;
  const wakeEnd = wakeStart < 0 ? 0 : wakeStart + wake.length;
  const framed = `\n\n${prompt}\n\n`;
  const marker = `\n\n${NATIVE_HUMAN_INPUT_GUIDANCE}\n\n`;
  const start = framed.indexOf(marker, wakeEnd);
  if (start >= 0 && framed.indexOf(marker, start + 1) >= 0) return;
  // Older full inputs can be assignment-only. Never count an attested wake as assignment.
  let bodies = wakeStart < 0 ? [prompt] : [prompt.slice(0, wakeStart), prompt.slice(wakeEnd)];
  if (start >= 0) {
    const assignment = framed.slice(start + marker.length, -2);
    const githubGuidance = `${NATIVE_GITHUB_ATTACHMENT_RECOVERY_GUIDANCE}\n\n`;
    bodies = [assignment === NATIVE_GITHUB_ATTACHMENT_RECOVERY_GUIDANCE ? ""
      : assignment.startsWith(githubGuidance) ? assignment.slice(githubGuidance.length) : assignment];
  }
  if (!bodies.every(body => text.includes(escape(body)))) return;
  const description = execution.task.description?.trim();
  const chunks = description ? bodies.flatMap(body => body.split(description)) : bodies;
  if (!chunks.some(chunk => chunk.trim())) return;
  return refusalPart({ kind: "protected_input", body: chunks.join("") }, chunks.map(escape).join(""));
}

/** Diagnose only a refused composed command, without changing the turn or stored input. */
function explainNativeTurnRefusal(execution: NativeExecutionInput, text: string, totalBytes: number, remainingBytes: number,
  continuation: ExecutionContinuationEnvelope | undefined, readState: NativeContinuationReadState | undefined, wake: string) {
  const sources: RefusalSource[] = [
    { kind: "task_description", body: execution.task.description ?? "" },
    ...[...(continuation?.humanResponses ?? []).map(answer => answer.result), ...execution.interactionResponses.map(answer => answer.response.result)]
      .map(result => ({ kind: "human_response", body: JSON.stringify(result) ?? "null" })),
    ...messageRefusalSources(continuation?.messages ?? [], readState),
  ];
  const rendered = Buffer.from(text);
  const located: Array<{ start: number; end: number }> = [];
  const parts = sources.sort((a, b) => b.body.length - a.body.length).flatMap(({ kind, body, unread }) => {
    if (!body.trim()) return [];
    const safe = body.replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, "");
    // History fields are encoded again inside the fenced wake JSON; an
    // assignment or highlighted request can instead be plain prompt text.
    for (const value of new Set([escape(escape(safe).replace(/</g, "\\u003c").replace(/>/g, "\\u003e")), escape(body), escape(body.trim()),
      ...(kind === "human_response" ? [body] : [])])) {
      const needle = Buffer.from(value);
      if (!needle.length) continue;
      let start = rendered.indexOf(needle);
      while (start >= 0 && located.some(part => start < part.end && start + needle.length > part.start)) {
        start = rendered.indexOf(needle, start + needle.length);
      }
      if (start < 0) continue;
      located.push({ start, end: start + needle.length });
      return [refusalPart({ kind, body, unread }, value)];
    }
    return [];
  });
  return measuredRefusal(parts, totalBytes, remainingBytes, () => requiredAssignmentPart(execution, text, wake));
}

function measuredRefusal(parts: RefusalPart[], totalBytes: number, remainingBytes: number, assignment?: () => RefusalPart | undefined) {
  const deficit = remainingBytes - NATIVE_TURN_COMMAND_MAX_BYTES;
  const single = parts.find(part => part.encodedBytes >= deficit);
  const unread = parts.filter(part => part.unread);
  const group = unread.length > 1 && unread.reduce((sum, part) => sum + part.encodedBytes, 0) >= deficit;
  const required = !single && !group ? assignment?.() : undefined;
  if (required) parts.push(required);
  const source = single ?? (required && required.encodedBytes >= deficit ? required : undefined);
  const error = new NativeTurnPromptExceedsCommandBoundError(source
    ? { kind: source.kind, bytes: source.bytes, remedies: nativePromptRefusalRemedies(source.kind) }
    : group ? { kind: "unread_messages", bytes: unread.reduce((sum, part) => sum + part.bytes, 0), count: unread.length,
        remedies: nativePromptRefusalRemedies("unread_messages") }
      : { kind: "command", bytes: totalBytes, measure: "command", remedies: nativePromptRefusalRemedies("command") });
  error.promptMeasure = { totalBytes, limitBytes: NATIVE_TURN_COMMAND_MAX_BYTES,
    parts: parts.sort((a, b) => b.encodedBytes - a.encodedBytes).slice(0, 8).map(({ kind, bytes, encodedBytes, copies }) => ({ kind, bytes, encodedBytes, copies })) };
  return error;
}

// JSONB can reorder keys. Match the sent rows structurally, in sent order.
function ownedCompactRows<T extends { id: string }>(sent: unknown, owned: readonly T[] | undefined): T[] | undefined {
  if (!Array.isArray(sent) || !Array.isArray(owned)) return;
  const byId = new Map<string, T>(owned.map(row => [row?.id, row]));
  const rows: T[] = [];
  for (const entry of sent) {
    const row = byId.get(entry?.id);
    if (!row || !isDeepStrictEqual(entry, row)) return;
    byId.delete(row.id);
    rows.push(row);
  }
  return rows;
}

/** Count only fields sent by buildNativeContinuationPrompt, not bootstrap or suffix text. */
function compactRefusalParts(eventsText: string, execution: NativeExecutionInput, wakePayload: unknown, readState?: NativeContinuationReadState): RefusalPart[] {
  const continuation = normalizePaperclipWakePayload(wakePayload)?.executionContinuation;
  if (!continuation || continuation.companyId !== execution.binding.companyId || continuation.issueId !== execution.binding.issueId) return [];
  let events: { messages?: unknown; humanResponses?: unknown; taskChanges?: { description?: unknown } } | null;
  try { events = JSON.parse(eventsText); } catch { return []; }
  if (!events || JSON.stringify(events) !== eventsText) return [];
  const messages = ownedCompactRows(events.messages, continuation.resumeDelta?.messages);
  const answers = ownedCompactRows(events.humanResponses ?? [], continuation.humanResponses ?? []);
  if (!messages || !answers || messages.some(message => typeof message.body !== "string")) return [];
  const sources = messageRefusalSources(messages, readState);
  const description = events.taskChanges?.description;
  if (typeof description === "string") sources.push({ kind: "task_description", body: description });
  for (const answer of answers) sources.push({ kind: "human_response", body: JSON.stringify(answer.result) ?? "null" });
  // String fields are escaped in events JSON, then events is escaped in the envelope.
  return sources.filter(({ body }) => body.trim()).sort((a, b) => b.body.length - a.body.length).map(source =>
    refusalPart(source, escape(source.kind === "human_response" ? source.body : escape(source.body))));
}

/** Run the existing budgeter on the owned full-history part of an oversized command. */
export function fitComposedNativeTurn(payload: Record<string, unknown>, measure: (candidate: Record<string, unknown>) => number, input: {
  execution: NativeExecutionInput; wakePayload: unknown; readState?: NativeContinuationReadState;
  caseContext?: CaseExecutionContext; handoff: string; attachmentPrompt: string; queuedInput: string | null; resumed: boolean; dryRun?: boolean;
}): Record<string, unknown> | undefined {
  const { execution, handoff, resumed } = input;
  if (typeof payload.text !== "string") return;
  const base = resumed ? buildNativeModelEnvelope(execution, { resumedSession: true }) : buildNativeModelEnvelope(execution);
  if (!("task" in base)) {
    if (input.dryRun || handoff) return;
    const addition = [input.attachmentPrompt, input.queuedInput].filter(Boolean).join("\n\n");
    const events = addition ? `${base.events}\n\n${addition}` : base.events;
    if (payload.text !== JSON.stringify({ ...base, events })) return;
    const total = measure(payload);
    if (total <= NATIVE_TURN_COMMAND_MAX_BYTES) return;
    const parts = compactRefusalParts(base.events, execution, input.wakePayload, input.readState);
    if (parts.length) throw measuredRefusal(parts, total, total);
    return;
  }
  if (!base.task.prompt.endsWith(execution.task.prompt)) return;
  const prefix = execution.provider.kind === "codex" ? payload.text.match(/^\$[a-zA-Z0-9_-]+(?: \$[a-zA-Z0-9_-]+)*\n\n/)?.[0] ?? "" : "";
  let envelope: typeof base;
  const raw = payload.text.slice(prefix.length);
  try { envelope = JSON.parse(raw); } catch { return; }
  const addition = [input.attachmentPrompt, input.queuedInput].filter(Boolean).join("\n\n");
  const guidance = base.task.prompt.slice(0, base.task.prompt.length - execution.task.prompt.length);
  const compose = (prompt: string, packet = handoff) => `${packet ? `${packet}\n\n` : ""}${guidance}${prompt}${addition ? `\n\n${addition}` : ""}`;
  if (envelope?.schema !== base.schema || envelope.task?.identifier !== base.task.identifier || envelope.task?.title !== base.task.title ||
    envelope.task?.prompt !== compose(execution.task.prompt) || JSON.stringify(envelope) !== raw) return;
  const candidate = (prompt: string, packet?: string) => ({ ...payload,
    text: prefix + JSON.stringify({ ...envelope, task: { ...envelope.task, prompt: compose(prompt, packet) } }) });
  const wake = normalizePaperclipWakePayload(input.wakePayload);
  if (wake?.executionContinuation && (wake.executionContinuation.issueId !== execution.binding.issueId
    || wake.executionContinuation.companyId !== execution.binding.companyId)) return;
  const continuation = wake?.executionContinuation
    ? (input.wakePayload as { executionContinuation?: ExecutionContinuationEnvelope }).executionContinuation : undefined;
  const originalPrompt = execution.task.prompt;
  let originalWake = "";
  try {
    assertNativeFreshFallbackCoverage(execution, continuation);
  } catch (error) {
    if (error instanceof NativeTurnPromptExceedsCommandBoundError) return;
    throw error;
  }
  const readState = resumed ? input.readState : undefined;
  // Only shrink the handoff if the continuation cannot fit with it intact.
  const fitHandoffOrRefuse = (prompt: string, shown?: ExecutionContinuationEnvelope): Record<string, unknown> | undefined => {
    let handoffFit: Record<string, unknown> | undefined;
    const packet = handoff ? shortenNativeHandoffReplies(handoff, execution.binding.issueId, packet => {
      const next = candidate(prompt, packet);
      if (measure(next) > NATIVE_TURN_COMMAND_MAX_BYTES) return false;
      handoffFit = next;
      return true;
    }) : handoff;
    if (handoffFit) return handoffFit;
    if (input.dryRun) return;
    const total = measure(payload);
    if (total <= NATIVE_TURN_COMMAND_MAX_BYTES) return;
    const remaining = candidate(prompt, packet);
    throw explainNativeTurnRefusal(execution, String(remaining.text), total, measure(remaining), shown, readState, originalWake);
  };
  if (continuation?.version !== 1) return fitHandoffOrRefuse(originalPrompt);
  const caseWake = caseWakeWithInstructionReference(input.wakePayload, input.caseContext);
  let assignmentMarkdown = originalPrompt;
  const render = (value: ExecutionContinuationEnvelope) => selectPaperclipPromptSections({
    paperclipWake: { ...(caseWake as Record<string, unknown>), executionContinuation: value },
    paperclipTaskMarkdownAssignment: "Task assignment is already in the full prompt.",
    conversationMode: execution.provider.kind === "pi_rpc" && execution.provider.conversationMode === true,
  }, { resumedSession: false, includeCommunicationGuidance: false, nativeWakeReaderAvailable: true, assignmentMarkdown }).wakePrompt;
  const locate = () => {
    const originalWake = render(continuation);
    if (!originalWake) return "";
    // JSONB can reorder keys in the saved wake; require one full-block match.
    const orderedPrompt = orderIndependentWakeMatch(originalPrompt), orderedWake = orderIndependentWakeMatch(originalWake);
    const index = orderedPrompt.indexOf(orderedWake);
    return index < 0 || orderedPrompt.indexOf(orderedWake, index + 1) >= 0
      ? "" : originalPrompt.slice(index, index + originalWake.length);
  };
  originalWake = locate();
  if (!originalWake) { assignmentMarkdown = ""; originalWake = locate(); }
  if (!originalWake) return fitHandoffOrRefuse(originalPrompt);
  let prompt = originalPrompt;
  let least = { size: Infinity, prompt, shown: continuation };
  try {
    boundNativeExecutionContinuation(continuation, value => {
      if (value !== continuation) (value.coverage as NativeContinuationCoverage).nativeSessionId = execution.session.normalizedSessionId ?? undefined;
      prompt = value !== continuation ? originalPrompt.replace(originalWake, () => render(value)) : originalPrompt;
      const next = candidate(prompt), bytes = measure(next);
      // The dry-run reserve can give differently sized envelopes the same bound.
      const size = input.dryRun ? Buffer.byteLength(JSON.stringify(next.text)) : bytes;
      if (size < least.size) least = { size, prompt, shown: { ...value } };
      return bytes;
    }, readState,
    operationId => { try { return ["GET", "HEAD"].includes(runnerApiOperation(operationId).method); } catch { return false; } },
    operationId => ["PATCH /api/issues/{id}", "POST /api/issues/{id}/comments", "PUT /api/issues/{id}/documents/{key}"].includes(operationId)
      && isNativeWriteOperation(operationId),
    "completionSources" in execution ? execution.completionSources?.criteria.flatMap(({ source }) => source.kind === "comment" ? [source.id] : []) : undefined,
    input.dryRun);
  } catch (error) {
    if (error instanceof NativeTurnPromptExceedsCommandBoundError) return fitHandoffOrRefuse(least.prompt, least.shown);
    throw error;
  }
  return candidate(prompt);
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
