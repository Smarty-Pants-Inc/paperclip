import { agentCommentaryToolInputSchema, setIssueTitleSchema } from "@paperclipai/shared";
import { badRequest } from "../../errors.js";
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

export function normalizeRequestHumanInputArguments(input: Record<string, unknown>) {
  const interactionKind = requiredRunnerString(input.interactionKind);
  return {
    ...input,
    interactionKind,
    prompt: requiredRunnerString(input.prompt),
    idempotencyKey: requiredRunnerString(input.idempotencyKey),
    title: requiredRunnerString(input.title),
    continuationPolicy: requiredRunnerString(input.continuationPolicy),
    targetRevisionId: nullableProviderId(input.targetRevisionId),
    payload: interactionKind === "project_git_authorization"
      ? { projectGitAuthorization: { version: 1, projectId: requiredRunnerString(record(input.payload).projectId) } }
      : record(input.payload),
  };
}

export function normalizeSetTaskTitleArguments(input: Record<string, unknown>) {
  const parsed = setIssueTitleSchema.parse(input);
  requiredRunnerString(parsed.idempotencyKey);
  return parsed;
}

export function normalizeSetDependenciesArguments(input: Record<string, unknown>) {
  if (!Array.isArray(input.blockedByTaskIds)) throw new Error("paperclip_runner_tool_input_invalid");
  return {
    ...input,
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

export function normalizeRegisterDeliverableArguments(input: Record<string, unknown>) {
  return {
    ...input,
    idempotencyKey: requiredRunnerString(input.idempotencyKey),
    ...normalizeNativeRunnerFileHandoffInput(deliverableFileInput(input)),
  };
}

/** What the policy decides on for a gated action: the arguments exactly as the action will use them. */
export function effectiveRunnerActionArguments(tool: string, input: Record<string, unknown>): Record<string, unknown> {
  switch (tool) {
    case "request_human_input": return normalizeRequestHumanInputArguments(input);
    case "set_task_title": return normalizeSetTaskTitleArguments(input);
    case "set_dependencies": return normalizeSetDependenciesArguments(input);
    case "submit_complaint":
    case "submit_suggestion": return normalizeCommentaryArguments(tool, input);
    case "register_deliverable": return normalizeRegisterDeliverableArguments(input);
    default: return input;
  }
}
