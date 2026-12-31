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

export function refusalMessage(tool: string, error: unknown): string | undefined {
  const refusal = error instanceof Error ? refusals.get(error) : undefined;
  return refusal?.tool === tool ? refusal.message : undefined;
}

export function externalToolRefusal(tool: string, error: unknown) {
  const message = refusalMessage(tool, error);
  if (message === undefined) throw error;
  return { outcome: "failed", error: message.slice(0, 4_096) };
}
