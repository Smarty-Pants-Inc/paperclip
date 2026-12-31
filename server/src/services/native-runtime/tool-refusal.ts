import { z } from "zod";
import { HttpError } from "../../errors.js";

// Keep the exception (including its class and details) for the server. Only
// the deciding code can attach public text. Bind it to the operation: a
// nested tool's refusal says nothing about an enclosing script's effects.
const refusals = new WeakMap<Error, { tool: string; message: string }>();

export function refused<T extends Error>(tool: string, error: T, message = error.message): T {
  if (!("code" in error && error.code === "semantic_tool_outcome_unknown")) {
    refusals.set(error, { tool, message });
  }
  return error;
}

/** Only wrap synchronous validation of the caller's input, never a handler,
 * receipt read, response parser or other I/O. Zod diagnostics can include
 * supplied values, so return only a field name from the schema. */
export function checkToolInput<T>(tool: string, parse: () => T, options?: { allowForbidden?: boolean }): T {
  try {
    return parse();
  } catch (error) {
    if (error instanceof z.ZodError) {
      const field = error.issues[0]?.path[0];
      const hint = typeof field === "string" && /^[a-zA-Z][a-zA-Z0-9_]{0,63}$/.test(field) ? `: check ${field}` : "";
      throw refused(tool, error, `Invalid input for ${tool}${hint}.`);
    }
    if (error instanceof Error && (error instanceof HttpError
      ? [400, 404, 422].includes(error.status) || (error.status === 403 && options?.allowForbidden === true)
      : error.message === "paperclip_runner_tool_input_invalid")) {
      throw refused(tool, error);
    }
    throw error;
  }
}

export function refusalMessage(tool: string, error: unknown): string | undefined {
  const refusal = error instanceof Error ? refusals.get(error) : undefined;
  return refusal?.tool === tool ? refusal.message : undefined;
}

export function externalToolRefusal(tool: string, error: unknown) {
  const message = refusalMessage(tool, error);
  if (message === undefined) throw error;
  return { outcome: "failed", error: message.slice(0, 4_096) };
}
