import type { PaperclipTurnContext } from "@paperclipai/adapter-utils/server-utils";
import { resolvePaperclipRunnerCursorMode, resolvePaperclipRunnerPiThinkingLevel } from "@paperclipai/adapter-utils";
import { createHash } from "node:crypto";
import { buildNativeContinuationPrompt, fitsShortTurn, leftOutMessagesNote, newestInShortTurn } from "./native-continuation.js";
import { openingHistory, openingHistoryReceipt, type OpeningHistory, type OpeningHistoryReceipt } from "./opening-history-receipt.js";
import { nativeSha256 } from "./canonical.js";
import type {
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
  parseNativeExecutionInput,
  canonicalNativeRuntimeContextDigest, PAPERCLIP_EXECUTION_FINISH_INSTRUCTION, PAPERCLIP_CONVERSATION_REPLY_INSTRUCTION,
  resolveQualifiedAcpxProfile,
} from "../../vendor/paperclip-runner/index.js";
import {
  boundInteractionResponsesForRunnerTurn,
  continuationMessageRevisions,
  runnerCommandBytes,
  parseObject,
  isPaperclipExternalChatContractTurn,
  isPaperclipExternalChatQuestionResponseTurn,
  normalizePaperclipWakePayload,
  selectPaperclipPromptSections,
} from "@paperclipai/adapter-utils/server-utils";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import type { ConfirmationTurns } from "../queued-interaction-response.js";

// One runner turn travels in a ~510 KiB PRP command. Keep the task prompt below
// 400 KB, reserve room for the rest of the wake, and give history what remains.
const RUNNER_TURN_PROMPT_MAX_BYTES = 400_000;
// The rest of the wake includes the inline wake comments, which run
// preparation caps at 8 comments and 12,000 characters in total
// (MAX_INLINE_WAKE_COMMENT_BODY_TOTAL_CHARS). Even at 6 bytes per character
// after escaping they need 72 KB; the remainder covers the other wake text.
const RUNNER_TURN_WAKE_RESERVE_BYTES = 96_000;
const RUNNER_TURN_HISTORY_MIN_BYTES = 32_000;

const NATIVE_GITHUB_ATTACHMENT_RECOVERY_GUIDANCE = [
  "## GitHub attachment recovery navigation",
  "Paperclip owns recovery navigation for unavailable GitHub attachments. It may append an authenticated task link after an accepted response, only when the current source remains authorized and a safe configured Paperclip URL is available. The model does not select or authorize that link.",
  "A task URL missing from your prompt or tool results is not evidence that no task link can be provided; do not claim that a link is unavailable merely because you cannot see its URL. Do not invent a URL or promise that a link will appear. Briefly explain the unavailable input and ask the user to attach it directly to this Paperclip task or paste the needed text. Never infer the file's contents or substitute an older file.",
].join("\n");

/** Closed constructor: callers cannot spread legacy context or environment data. */
export interface BuildNativeExecutionInput {
  /** Receives the task prompt and the continuation messages it delivers whole. */
  /**
   * Receives the task prompt, the continuation messages the turn delivers whole,
   * and those the bootstrap prompt delivers whole. The runner can still replace
   * a failed resume with the bootstrap envelope after this point.
   * Fork: and what each of the two did with the messages it did not deliver whole (opening-history-receipt.ts).
   */
  onDeliveredContinuationMessages?: (prompt: string, delivered: Record<string, string>, bootstrapDelivered: Record<string, string>,
    history: OpeningHistoryReceipt) => void;
  onOpeningHumanResponses?: (prompt: string, responses: Record<"bootstrap" | "resume", Record<string, string>>) => void;
  companyId: string;
  runId: string;
  issue: {
    id: string;
    identifier: string | null;
    title: string;
    description: string | null;
    workMode: string;
    conversationAgentId?: string | null;
    /** The task notice (task-notice.ts) for a short turn; the task prompt already carries it. */
    notice?: string | null;
  };
  taskPrompt: string;
  resumeAcceptedTurn?: boolean;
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
    /** The previous run submitted no task brief (a session control run): the session holds an older brief. */
    deliveredNoBrief?: boolean;
    githubReviewConfigurationKeys?: string[];
    nativeExecutionInput?: {
      binding: { companyId: string; runId: string; issueId: string; agentId: string };
      session: { normalizedSessionId: string | null };
      task: { prompt: string };
      continuationPrompt?: string | null;
    };
  } | null;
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
  provider?: "cursor_cloud" | "codex" | "opencode" | "pi_rpc" | "claude_managed" | "aws_agentcore" | "azure_foundry" | "acpx" | "openai_dot" | "grok_bot" | "muse";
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
  azureFoundryProfile?: Extract<
    NativeExecutionInputV5["provider"],
    { kind: "azure_foundry" }
  >["azureFoundryProfile"];
  maxEstimatedSessionCostUsd?: number;
  invocationLimits?: Extract<
    NativeExecutionInputV5["provider"],
    { kind: "aws_agentcore" }
  >["invocationLimits"];
  lifecyclePolicy?: NativeExecutionInputV5["session"]["lifecyclePolicy"];
  executionMode?: "default" | "plan";
  planningContext?: NativePlanningContext | null;
  interactionResponses?: NativeInteractionResponseEnvelope[];
  /** Ours: the verified external-chat answer this run carries was withheld (its ids hold a registered value). */
  withheldExternalChatAnswer?: boolean;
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
  // A missing response is not proof of withholding. Only runtime selection can attest the filtered chain.
  const withheldExternalChatAnswer = input.withheldExternalChatAnswer === true && !question;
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
  // Build the full bootstrap through the same owner as legacy adapters.
  // Verified native resume selection stays at the existing session boundary.
  const assignmentPrompt = input.taskPrompt;
  // The envelope copies these beside the task prompt; they get their own share.
  const interactionResponses = boundInteractionResponsesForRunnerTurn(input.interactionResponses ?? []);
  // The typed delivery, not a matching word or id in history, assigns the work.
  const owned = interactionResponses.filter(({ kind, response }) =>
    (kind === "request_confirmation" || kind === "request_checkbox_confirmation") && response.status === "accepted"
    && !(response.result as Record<string, unknown> | null)?.toolAction);
  // Name the cards: what holds for one of them is wrong for the next.
  const turns = (wake?.confirmationTurns ?? {}) as Partial<ConfirmationTurns>;
  const others = (ids: string[] | undefined) => (ids ?? []).filter(id => !owned.some(row => row.interactionId === id));
  const later = others(turns.later), held = others(turns.held), past = others(turns.past).slice(-12);
  // A yes that comes along with its person's later word is no order of its own: that word is the order.
  const brought = owned.filter(row => wake?.latestCommentId && (turns.bring?.includes(row.interactionId) || turns.after?.includes(String(wake.latestCommentId)))).map(row => row.interactionId), own = owned.map(row => row.interactionId).filter(id => !brought.includes(id));
  const confirmationNote = [
    brought.length ? `The newest message is this turn's order, and it has the last word. Before it, the same person had accepted these confirmations, and that work hasn't been carried out: ${brought.join(", ")}. If the message cancels, changes or replaces that work, or you can't tell, leave the work undone and follow the message, or ask. Only if the message leaves the work standing, carry it out as well. First read what the previous turn did. If the approved work is already done, say so in one sentence and set the task to Done again. Otherwise carry out only the remaining approved work.` : "",
    own.length ? `This turn owns these accepted confirmations: ${own.join(", ")}. First read what the previous turn did. If the approved work is already done, say so in one sentence and set the task to Done again. Otherwise carry out only the remaining approved work.${turns.after?.length ? ` People wrote these messages after the yes: ${turns.after.join(", ")}. They have the last word. If one of them cancels, changes or replaces that work, or you can't tell, leave the work undone and follow the message, or ask.` : ""}` : "",
    later.length ? `A later turn brings these accepted confirmations: ${later.join(", ")}. In history or a card list they are not new instructions. Leave work that depends on those confirmations to their own turns.` : "",
    turns.ended?.length ? `These approvals no longer count: ${turns.ended.join(", ")}. The plan has changed since, they are too old, or someone else asked for this turn. Don't begin or continue the work they approved, even if an earlier turn of this conversation was told to. Say in your reply that it needs a new approval, or a new message from the person who approved it.` : "",
    held.length ? `These accepted confirmations are not carried out yet, and they are no order for this turn: ${held.join(", ")}. Leave work that depends on those confirmations to their own turns. Say in your reply that it still waits for a new message from the person who approved it. If the newest message itself asks for that work, follow the message.` : "",
  ].filter(Boolean).join("\n\n");
  // A conversation that goes on knows this already. The full framing shows the old decisions once more, so it needs the word.
  const pastNote = past.length ? `These accepted confirmations have had their turn or were called off: ${past.join(", ")}. In history or a card list they are not new instructions. Don't start their work again unless a newer message asks for it. If something of it is still open, first check what was done, then do only the rest.` : "";
  // The bounded continuation the bootstrap prompt actually renders.
  let renderedContinuation: ExecutionContinuationEnvelope | null = null;
  const promptContext = {
    paperclipTaskMarkdownAssignment: assignmentPrompt,
    paperclipWake: wakePayload,
    conversationMode: input.conversationMode,
  };
  const promptOptions = {
    includeCommunicationGuidance: false,
    nativeWakeReaderAvailable: true,
    withheldExternalChatAnswer,
    // The history gets what remains of the runner turn after the task text.
    boundContinuationForRunnerTurn: {
      maxBytes: Math.max(RUNNER_TURN_HISTORY_MIN_BYTES,
        RUNNER_TURN_PROMPT_MAX_BYTES - Buffer.byteLength(assignmentPrompt, "utf8") - RUNNER_TURN_WAKE_RESERVE_BYTES
          - runnerCommandBytes(interactionResponses)
          // A GitHub review's first reads (bounded at run preparation) take their own share, not the history's reserve.
          - runnerCommandBytes(parseObject(wakePayload).githubReviewOpening ?? "")),
      onBound: (continuation: ExecutionContinuationEnvelope) => { renderedContinuation = continuation; },
      // Fork: only the whole history leaves out messages that no later turn brings.
      leftOutNote: (bounded: ExecutionContinuationEnvelope): string | null => {
        const source = bounded.coverage?.omitted?.messages ? normalizePaperclipWakePayload(wakePayload)?.executionContinuation : null;
        return source ? leftOutMessagesNote(source, bounded.messages) : null;
      },
    },
  };
  const externalChatContract = isPaperclipExternalChatContractTurn(wakePayload);
  const externalChatTurn = externalChatContract || isPaperclipExternalChatQuestionResponseTurn(wakePayload, withheldExternalChatAnswer);
  const configuredGitHubSkillKeys = new Set(input.githubInstructionSkillKeys ?? []);
  const configuredGitHubSkills = externalChatTurn && wake?.externalChatProvider === "github"
    ? input.runtimeContext.skills.filter((skill) => configuredGitHubSkillKeys.has(skill.key))
    : [];
  // Native skill invocation reads task.description. Project only verified skill
  // names here; never restore the first provider message or scan untrusted text.
  const externalChatSkillDescription = configuredGitHubSkills.length > 0
    ? `Configured GitHub instruction skills:\n${configuredGitHubSkills.map((skill) => `/${skill.runtimeName}`).join("\n")}`
    : null;
  const renderTaskPrompt = ({ taskContextNote, wakePrompt }: ReturnType<typeof selectPaperclipPromptSections>) => [
    wakePrompt,
    confirmationNote,
    pastNote,
    // Fork: the restored copy can predate the interrupted opening even on
    // the same thread. Preserve its input, but warn against acting twice.
    input.resumeAcceptedTurn ? "The last turn was cut short and may already have taken action. Check what happened before continuing." : "",
    // Clarify workspace ownership in the assignment, not in the saved system
    // prompt: changing that prompt invalidates existing session checkpoints.
    input.provider === "pi_rpc" && input.issue.workMode === "standard" && !input.conversationMode && !externalChatTurn
      ? "Ending your turn does not transfer files to a child task. If the assignee needs a file, include the exact text you may share in create_task's description or initialPlan, or cite a task document or pushed commit they can read. A local path alone is not enough. For a missing input from another agent, check the source task's accessible documents and comments before asking a person."
      : "",
    // Durable task questions must survive the current provider turn.
    // Keep routing visible before deferred tool discovery; usage belongs in the tool schema.
    "Use Paperclip's request_human_input for durable task questions. Before reporting a human-owned blocker, save the exact question or choices with continuationPolicy:wake_assignee (omit resolverPolicy for questions; use resolverPolicy:human_only only for confirmations or reviews). Cite interaction:<id> from its saved receipt in evidence. Reuse an existing active request; a blocker description alone does not ask the user.",
    externalChatTurn && wake?.externalChatProvider === "github"
      ? NATIVE_GITHUB_ATTACHMENT_RECOVERY_GUIDANCE
      : "",
    taskContextNote,
  ]
    .filter((section) => section.length > 0)
    .join("\n\n");
  let taskPrompt = renderTaskPrompt(selectPaperclipPromptSections(promptContext, promptOptions));
  let resumedTaskPrompt: string | undefined;
  let resumedContinuation: ExecutionContinuationEnvelope | null = null;
  const githubReaderResume = input.resumedSession && input.previousTurn && !input.conversationMode &&
    externalChatContract && wake?.externalChatProvider === "github" && wake.fallbackFetchNeeded === true;
  const continuation = githubReaderResume ? normalizePaperclipWakePayload(wakePayload)?.executionContinuation : null;
  // The closed reader still needs its authenticated wake and publication contract.
  // Use the normal renderer with the verified delta instead of replaying the full history.
  if (continuation?.resumeDelta && continuation.resumeDelta.baseRunId === input.previousTurn?.runId &&
      continuation.companyId === input.companyId && continuation.issueId === input.issue.id &&
      !continuation.interruptedRunId && !continuation.priorWorkspace) {
    const compactPrompt = renderTaskPrompt(selectPaperclipPromptSections(promptContext, {
      ...promptOptions,
      resumedSession: true,
      boundContinuationForRunnerTurn: {
        ...promptOptions.boundContinuationForRunnerTurn,
        onBound: (value) => { resumedContinuation = value; },
        leftOutNote: undefined,
        keptConversation: true,
      },
    }));
    if (runnerCommandBytes(compactPrompt) < runnerCommandBytes(taskPrompt)) {
      resumedTaskPrompt = compactPrompt;
    }
  }
  // A planning task's input pins the Plan again after task-context built the brief its digest covers (an edit between
  // the two reaches the planning snapshot only), so a planning turn keeps the full framing.
  const continuationPrompt = input.resumedSession === true && input.conversationMode !== true && input.previousTurn && executionMode !== "plan"
    ? buildNativeContinuationPrompt({
        wakePayload: input.wakePayload, previousRunId: input.previousTurn.runId, confirmationNote, confirmationIds: owned.map(row => row.interactionId),
        previousIssue: input.previousTurn.deliveredNoBrief ? null : input.previousTurn.task, previousGitHubReviewConfigurationKeys: input.previousTurn.githubReviewConfigurationKeys,
        allowExternalChat: true, issue: input.issue,
      }) : undefined;
  // Fork: without a form of its own, the kept conversation gets the bootstrap: it says what the conversation saw before.
  const seenBefore = normalizePaperclipWakePayload(wakePayload)?.executionContinuation?.resumeDelta;
  if (input.resumedSession === true && !continuationPrompt && !resumedTaskPrompt && (seenBefore?.shownCut || seenBefore?.cutTurnMessageIds)) {
    taskPrompt = renderTaskPrompt(selectPaperclipPromptSections(promptContext, { ...promptOptions,
      boundContinuationForRunnerTurn: { ...promptOptions.boundContinuationForRunnerTurn, keptConversation: true } }));
  }
  const completionSources = !externalChatTurn && !input.conversationMode && input.taskPrompt.trim()
    ? verifiedCompletionSources(input.turnContext, input.completionContract.sources ?? [])
    : [];
  const piConversation = input.provider === "pi_rpc" && input.conversationMode === true && input.issue.conversationAgentId === input.agentId;
  const runtimeContext = piConversation ? structuredClone(input.runtimeContext) : input.runtimeContext;
  if (piConversation) {
    runtimeContext.prompt.text = runtimeContext.prompt.text.replace(PAPERCLIP_EXECUTION_FINISH_INSTRUCTION, PAPERCLIP_CONVERSATION_REPLY_INSTRUCTION);
    runtimeContext.prompt.digest = createHash("sha256").update(runtimeContext.prompt.text).digest("hex");
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
  }
  const prepared = {
    schema: input.grokEffort !== undefined || input.grokDisableWebSearch !== undefined ? "paperclip.native-execution-input.v10"
      : input.claudeEffort !== undefined ? "paperclip.native-execution-input.v9"
      : input.homeMode === "preconfigured" ? "paperclip.native-execution-input.v7" : "paperclip.native-execution-input.v5",
    ...(input.grokEffort !== undefined || input.grokDisableWebSearch !== undefined || input.claudeEffort !== undefined || input.homeMode === "preconfigured" ? { homeMode: input.homeMode ?? "isolated" } : {}),
    ...((input.initialCommunicationGuidance || input.freshSessionHandoff) ? {
      initialCommunicationGuidance: [input.initialCommunicationGuidance, input.freshSessionHandoff].filter(Boolean).join("\n\n"),
    } : {}),
    ...(continuationPrompt !== undefined ? { continuationPrompt } : {}),
    ...(resumedTaskPrompt ? { resumedTaskPrompt } : {}),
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
          : input.provider === "azure_foundry"
            ? "azure_foundry_agent_api"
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
      : input.provider === "azure_foundry"
        ? {
            kind: "azure_foundry",
            model: input.model ?? null,
            azureFoundryProfile: input.azureFoundryProfile,
            maxEstimatedSessionCostUsd: input.maxEstimatedSessionCostUsd,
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
    interactionResponses,
    credentialBindings: [],
    runtimeContext,
  };
  // Report the messages this turn delivers whole, from the structures it sends:
  // the compact resume delta when present, else the bounded bootstrap history.
  if (input.onDeliveredContinuationMessages) {
    const resumePrompt = (prepared as { continuationPrompt?: string | null }).continuationPrompt;
    const bootstrapDelivered = renderedContinuation
      ? continuationMessageRevisions((renderedContinuation as ExecutionContinuationEnvelope).messages ?? []) : {};
    // Fork: the messages each form was rendered from, and what it did with those it did not carry whole.
    const source = normalizePaperclipWakePayload(wakePayload)?.executionContinuation;
    const historyOf = (of: OpeningHistory["of"], shown: ExecutionContinuationEnvelope["messages"] | undefined, noted: number) => {
      const messages = of === "snapshot" ? source?.messages : source?.resumeDelta?.messages;
      return source && Array.isArray(messages) && Array.isArray(shown)
        ? openingHistory({ of, source: messages, shown, noted, continuation: source, fitsShortTurn, newestInShortTurn }) : null;
    };
    const boundedHistory = (of: OpeningHistory["of"], bounded: ExecutionContinuationEnvelope | null) =>
      historyOf(of, bounded?.messages, bounded?.coverage?.omitted?.messages ?? 0);
    const bootstrapHistory = boundedHistory("snapshot", renderedContinuation);
    let history: OpeningHistory | null = null;
    let delivered: Record<string, string> = {};
    if (typeof resumePrompt === "string" && resumePrompt) {
      try {
        const events = JSON.parse(resumePrompt) as { messages?: unknown };
        delivered = Array.isArray(events.messages) ? continuationMessageRevisions(events.messages) : {};
        history = historyOf("delta", events.messages as ExecutionContinuationEnvelope["messages"] | undefined, 0);
      } catch {
        delivered = {};
      }
    } else if (resumedTaskPrompt && resumedContinuation) {
      delivered = continuationMessageRevisions((resumedContinuation as ExecutionContinuationEnvelope).messages);
      history = boundedHistory("delta", resumedContinuation);
    } else {
      delivered = bootstrapDelivered;
      history = bootstrapHistory;
    }
    input.onDeliveredContinuationMessages(prepared.task.prompt, delivered, bootstrapDelivered,
      openingHistoryReceipt(history, bootstrapHistory));
  }
  if (input.onOpeningHumanResponses) {
    const resumePrompt = (prepared as { continuationPrompt?: string | null }).continuationPrompt;
    const revisions = (responses: ExecutionContinuationEnvelope["humanResponses"], bootstrap: boolean) =>
      Object.fromEntries((responses ?? []).filter(({ kind, result }) => result && typeof result === "object"
        && !("resultOmitted" in result && result.resultOmitted === true)
        && (kind !== "ask_user_questions" || ("answers" in result && Array.isArray(result.answers))))
        .map(response => [response.id, nativeSha256(bootstrap
          ? JSON.parse(JSON.stringify(response, (_key, value) => typeof value === "string" ? value.replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, "") : value))
          : response)]));
    input.onOpeningHumanResponses(prepared.task.prompt, {
      bootstrap: revisions((renderedContinuation as ExecutionContinuationEnvelope | null)?.humanResponses, true),
      resume: revisions(resumePrompt ? JSON.parse(resumePrompt).humanResponses : undefined, false),
    });
  }
  return parseNativeExecutionInput(input.provider === "muse" ? { ...prepared,
    schema: "paperclip.native-execution-input.v8", provider: { kind: "muse", model: null, binding: input.museBinding, bridgeRevision: "muse-v1" },
    workspace: { access: "none", cwd: null, repoUrl: null, repoRef: null, branchName: null },
    session: { ...prepared.session, driverKind: "muse_external", lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } }
  } : ["openai_dot", "grok_bot"].includes(input.provider ?? "") ? { ...prepared,
    schema: "paperclip.native-execution-input.v6", provider: { kind: input.provider, model: null, binding: input.dotBinding },
    workspace: { access: "none", cwd: null, repoUrl: null, repoRef: null, branchName: null },
    session: { ...prepared.session, driverKind: input.provider === "grok_bot" ? "grok_bot_mcp" : "openai_dot_mcp", lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } }
  } : prepared) as NativeExecutionInputV5 | NativeExecutionInputV6 | NativeExecutionInputV7 | NativeExecutionInputV8 | NativeExecutionInputV9 | NativeExecutionInputV10;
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
