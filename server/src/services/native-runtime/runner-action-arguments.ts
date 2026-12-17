import { agentCommentaryToolInputSchema, createIssueThreadInteractionSchema, setIssueTitleSchema } from "@paperclipai/shared";
import { badRequest, unprocessable } from "../../errors.js";
import { prepareCreateInteractionInput, type PreparedInteraction } from "../issue-thread-interactions.js";
import { normalizeNativeRunnerFileHandoffInput, type NativeRunnerFileHandoffInput } from "./native-runner-file-handoff.js";

/**
 * The arguments of each gated Runner action as the action executes them.
 *
 * An action trims, lowercases or reshapes its arguments before it acts. The tool-access policy decides on the
 * result of these functions and the action runs on the result of the same functions, so a policy condition
 * never sees text the action does not use. An argument that is invalid throws here, with the error the action
 * itself would throw.
 */

/** A non-blank string, trimmed; anything else is invalid input. */
export function requiredRunnerString(value: unknown): string {
  if (typeof value !== "string" || value.trim() === "") throw new Error("paperclip_runner_tool_input_invalid");
  return value.trim();
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function nullableProviderId(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  const normalized = requiredRunnerString(value);
  return normalized === "null" || normalized === "undefined" ? null : normalized;
}

export function normalizeSetTaskTitleArguments(input: Record<string, unknown>) {
  const parsed = setIssueTitleSchema.parse(input);
  requiredRunnerString(parsed.idempotencyKey);
  return parsed;
}

export function normalizeSetDependenciesArguments(input: Record<string, unknown>) {
  if (!Array.isArray(input.blockedByTaskIds)) throw new Error("paperclip_runner_tool_input_invalid");
  return {
    idempotencyKey: requiredRunnerString(input.idempotencyKey),
    blockedByTaskIds: input.blockedByTaskIds.map(requiredRunnerString),
  };
}

export function normalizeCommentaryArguments(tool: "submit_complaint" | "submit_suggestion", input: Record<string, unknown>) {
  const parsed = agentCommentaryToolInputSchema.safeParse(input);
  if (!parsed.success) throw badRequest("Feedback accepts only a nonempty body of at most 524288 characters and a retry key of at most 240 characters");
  return { ...parsed.data, kind: tool === "submit_complaint" ? "complaint" as const : "suggestion" as const };
}

/** The typed file description register_deliverable reads from its raw arguments. */
export function deliverableFileInput(input: Record<string, unknown>): NativeRunnerFileHandoffInput {
  return {
    filename: typeof input.filename === "string" ? input.filename : "",
    contentType: typeof input.contentType === "string" ? input.contentType : "",
    byteSize: typeof input.byteSize === "number" ? input.byteSize : Number.NaN,
    sha256: typeof input.sha256 === "string" ? input.sha256 : "",
    contentRef: typeof input.contentRef === "string" ? input.contentRef : "",
    title: typeof input.title === "string" ? input.title : "",
  };
}

/** The deliverable as the handoff reads it, and nothing the action ignores. */
export function normalizeRegisterDeliverableArguments(input: Record<string, unknown>) {
  return {
    idempotencyKey: requiredRunnerString(input.idempotencyKey),
    ...normalizeNativeRunnerFileHandoffInput(deliverableFileInput(input)),
  };
}

const INTERACTION_KINDS = {
  confirmation: "request_confirmation",
  project_git_authorization: "request_confirmation",
  checkbox: "request_checkbox_confirmation",
  questions: "ask_user_questions",
  suggest_tasks: "suggest_tasks",
  item_verdicts: "request_item_verdicts",
} as const;

/**
 * The card request_human_input will write, prepared once: the arguments trimmed, the planning target inferred, the
 * server-owned fields refused, and the payload validated with the interaction schema's defaults applied. The writer
 * passes `create` on, the policy decides on `arguments`.
 */
export function prepareRequestHumanInputCard(input: Record<string, unknown>, issue: { id: string; workMode: string | null }) {
  const interactionKind = requiredRunnerString(input.interactionKind);
  const kind = INTERACTION_KINDS[interactionKind as keyof typeof INTERACTION_KINDS];
  if (!kind) throw new Error("paperclip_runner_interaction_kind_invalid");
  const prompt = requiredRunnerString(input.prompt);
  const idempotencyKey = requiredRunnerString(input.idempotencyKey);
  const title = requiredRunnerString(input.title);
  const continuationPolicy = requiredRunnerString(input.continuationPolicy);
  const targetRevisionId = nullableProviderId(input.targetRevisionId);
  const suppliedPayload: Record<string, any> = interactionKind === "project_git_authorization"
    ? { projectGitAuthorization: { version: 1, projectId: requiredRunnerString(record(input.payload).projectId) } }
    : record(input.payload);
  const suppliedTarget = record(suppliedPayload.target);
  const inferredPlanningTarget = targetRevisionId !== null
    && suppliedPayload.target === undefined
    && kind === "request_confirmation"
    && issue.workMode === "planning"
    ? { type: "issue_document", issueId: issue.id, key: "plan", revisionId: targetRevisionId }
    : null;
  if (targetRevisionId !== null && suppliedPayload.target === undefined && inferredPlanningTarget === null) {
    throw new Error('paperclip_runner_interaction_target_incomplete: targetRevisionId also requires payload.target = { type: "issue_document", key: "plan", revisionId } or a planning task with a plan document');
  }
  const normalizedPayload: Record<string, any> = inferredPlanningTarget !== null
    ? { ...suppliedPayload, target: inferredPlanningTarget }
    : suppliedTarget.type === "issue_document"
    ? {
        ...suppliedPayload,
        target: {
          ...suppliedTarget,
          issueId: suppliedTarget.issueId ?? issue.id,
          revisionId: suppliedTarget.revisionId ?? targetRevisionId,
        },
      }
    : suppliedPayload;
  if (kind === "request_confirmation" && normalizedPayload.toolAction !== undefined) {
    throw unprocessable("payload.toolAction is server-owned metadata and cannot be supplied when creating an interaction");
  }
  if (kind === "request_confirmation" && normalizedPayload.secretProposal !== undefined) {
    throw unprocessable("payload.secretProposal is server-owned metadata and cannot be supplied when creating an interaction");
  }
  const create = prepareCreateInteractionInput({
    kind,
    idempotencyKey,
    title,
    summary: prompt,
    ...(input.resolverPolicy === undefined ? {} : { resolverPolicy: input.resolverPolicy }),
    continuationPolicy,
    payload: {
      ...normalizedPayload,
      version: 1,
      prompt,
      ...(kind === "request_confirmation" ? {
        detailsMarkdown: normalizedPayload.detailsMarkdown ?? "",
        acceptLabel: normalizedPayload.acceptLabel ?? "Confirm",
        rejectLabel: normalizedPayload.rejectLabel ?? "Request changes",
        rejectRequiresReason: normalizedPayload.rejectRequiresReason ?? false,
        supersedeOnUserComment: normalizedPayload.supersedeOnUserComment ?? false,
      } : {}),
    },
  } as never);
  return {
    kind,
    interactionKind,
    targetRevisionId,
    create,
    arguments: {
      interactionKind,
      idempotencyKey,
      title: create.title ?? title,
      prompt,
      continuationPolicy: create.continuationPolicy,
      resolverPolicy: create.resolverPolicy,
      targetRevisionId,
      payload: create.payload as Record<string, unknown>,
    } as Record<string, unknown>,
  };
}

/**
 * The card as the interaction service will store it, after the company's resolver governance, the
 * git-authorization and quality-review overrides and the chat addressee: the values a policy decides on.
 */
export function governedRequestHumanInputArguments(
  prepared: PreparedInteraction,
  card: { interactionKind: string; targetRevisionId: string | null },
): Record<string, unknown> {
  const { data, normalizedData, policy, defaultAddresseeUserId } = prepared;
  return {
    interactionKind: card.interactionKind,
    idempotencyKey: data.idempotencyKey ?? undefined,
    title: data.title ?? undefined,
    prompt: data.summary ?? undefined,
    continuationPolicy: data.continuationPolicy,
    resolverPolicy: normalizedData.resolverPolicy,
    effectiveResolverPolicy: policy.effectiveResolverPolicy,
    targetRevisionId: card.targetRevisionId,
    addresseeUserId: data.addresseeUserId ?? defaultAddresseeUserId ?? undefined,
    payload: data.payload as Record<string, unknown>,
  };
}

/** The keys a zod schema declares, across every branch of a union and through refinements, transforms and wrappers. */
function schemaKeys(schema: unknown, seen: Set<unknown> = new Set()): Set<string> {
  const keys = new Set<string>();
  const visit = (node: any) => {
    if (!node || typeof node !== "object" || seen.has(node)) return;
    seen.add(node);
    if (node.shape && typeof node.shape === "object") for (const key of Object.keys(node.shape)) keys.add(key);
    if (Array.isArray(node.options)) for (const option of node.options) visit(option);
    const def = node.def ?? node._def;
    if (def) for (const next of [def.in, def.out, def.innerType, def.schema, def.left, def.right]) visit(next);
    if (typeof node.unwrap === "function") { try { visit(node.unwrap()); } catch { /* not a wrapper */ } }
  };
  visit(schema);
  return keys;
}

/** The payload keys the interaction schema declares for a card kind, or null when the schema cannot be read. */
function declaredPayloadKeys(kind: string): Set<string> | null {
  const options = (createIssueThreadInteractionSchema as unknown as { options?: Array<{ shape?: Record<string, any> }> }).options;
  const option = options?.find((candidate) => candidate.shape?.kind?.value === kind);
  const keys = schemaKeys(option?.shape?.payload);
  return keys.size > 0 ? keys : null;
}

const SCALAR_ARGUMENTS: Record<string, readonly string[]> = {
  request_human_input: [
    "interactionKind", "idempotencyKey", "title", "prompt", "continuationPolicy", "resolverPolicy", "effectiveResolverPolicy",
    "targetRevisionId", "addresseeUserId",
  ],
  set_task_title: ["title", "onlyIfProvisional", "idempotencyKey"],
  set_dependencies: ["idempotencyKey"],
  submit_complaint: ["body", "idempotencyKey", "kind"],
  submit_suggestion: ["body", "idempotencyKey", "kind"],
  register_deliverable: ["idempotencyKey", "filename", "title", "byteSize", "sha256", "contentRef", "contentType"],
};

/**
 * Whether a dotted condition path names something this action has: one of its arguments, an element of its list, or a
 * payload key its card kind declares. A path nothing has cannot be evaluated: a policy on it would never match.
 */
export function runnerActionArgumentPathKnown(tool: string, effective: Record<string, unknown>): (path: string) => boolean {
  const scalars = new Set(SCALAR_ARGUMENTS[tool] ?? []);
  const payload = tool === "request_human_input" ? record(effective.payload) : null;
  const kind = tool === "request_human_input"
    ? INTERACTION_KINDS[effective.interactionKind as keyof typeof INTERACTION_KINDS] : undefined;
  const payloadKeys = payload ? new Set([...(kind ? declaredPayloadKeys(kind) ?? [] : []), ...Object.keys(payload)]) : null;
  return (path: string) => {
    const [top, second, ...rest] = path.split(".");
    if (top === undefined || top === "") return false;
    if (scalars.has(top)) return second === undefined;
    if (tool === "set_dependencies" && top === "blockedByTaskIds") return second === undefined || (/^\d+$/u.test(second) && rest.length === 0);
    if (payload && top === "payload") return second === undefined || (payloadKeys?.has(second) ?? false);
    return false;
  };
}

export type RunnerActionDecisionArguments = {
  arguments: Record<string, unknown>;
  knownArgumentPath: (path: string) => boolean;
};

/** What the policy decides on for a gated action: the arguments exactly as the action will use them. */
export function effectiveRunnerAction(
  tool: string, input: Record<string, unknown>, issue: { id: string; workMode: string | null },
): RunnerActionDecisionArguments {
  const effective = ((): Record<string, unknown> => {
    switch (tool) {
      case "request_human_input": return prepareRequestHumanInputCard(input, issue).arguments;
      case "set_task_title": return normalizeSetTaskTitleArguments(input);
      case "set_dependencies": return normalizeSetDependenciesArguments(input);
      case "submit_complaint":
      case "submit_suggestion": return normalizeCommentaryArguments(tool, input);
      case "register_deliverable": return normalizeRegisterDeliverableArguments(input);
      default: return input;
    }
  })();
  return { arguments: effective, knownArgumentPath: runnerActionArgumentPathKnown(tool, effective) };
}
