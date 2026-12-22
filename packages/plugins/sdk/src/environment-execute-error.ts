/** Diagnostic evidence only. Never use this envelope to authorize cleanup or retry. */
export const ENVIRONMENT_EXECUTE_ERROR_CODE = "boat_command_possibly_ran" as const;
export type EnvironmentExecuteErrorCode = typeof ENVIRONMENT_EXECUTE_ERROR_CODE;

export const ENVIRONMENT_EXECUTE_EVIDENCE = ["ran", "not_recorded", "unknown"] as const;
export type EnvironmentExecuteEvidence = typeof ENVIRONMENT_EXECUTE_EVIDENCE[number];

export const ENVIRONMENT_EXECUTE_REASONS = [
  "network_error", "timeout", "aborted", "http_409", "http_5xx", "unreadable_response",
] as const;
export type EnvironmentExecuteReason = typeof ENVIRONMENT_EXECUTE_REASONS[number];

/** The command category is a closed identifier token, never provider free text. */
export const ENVIRONMENT_EXECUTE_CATEGORY_PATTERN = /^[a-z][a-z0-9_-]{0,47}$/;

export interface PluginEnvironmentExecuteErrorDiagnostic {
  errorCode: EnvironmentExecuteErrorCode;
  evidence?: EnvironmentExecuteEvidence;
  reason?: EnvironmentExecuteReason;
  httpStatus?: number | null;
  category?: string;
}

const SCHEMA = "paperclip/environment-execute-error/v1";

function field(value: unknown, name: string): unknown {
  if (!value || typeof value !== "object") return undefined;
  try { return Object.getOwnPropertyDescriptor(value, name)?.value; }
  catch { return undefined; }
}

function optionalEnum<T extends string>(value: unknown, allowed: readonly T[]): T | undefined {
  return allowed.includes(value as T) ? value as T : undefined;
}

function httpStatus(value: unknown): number | null | undefined {
  if (value === null) return null;
  return typeof value === "number" && Number.isInteger(value) && value >= 400 && value <= 599 ? value : undefined;
}

function category(value: unknown): string | undefined {
  return typeof value === "string" && ENVIRONMENT_EXECUTE_CATEGORY_PATTERN.test(value) ? value : undefined;
}

function sanitize(value: unknown): PluginEnvironmentExecuteErrorDiagnostic | null {
  if (field(value, "errorCode") !== ENVIRONMENT_EXECUTE_ERROR_CODE) return null;
  const evidence = optionalEnum(field(value, "evidence"), ENVIRONMENT_EXECUTE_EVIDENCE);
  const reason = optionalEnum(field(value, "reason"), ENVIRONMENT_EXECUTE_REASONS);
  const status = httpStatus(field(value, "httpStatus"));
  const cat = category(field(value, "category"));
  return {
    errorCode: ENVIRONMENT_EXECUTE_ERROR_CODE,
    ...(evidence ? { evidence } : {}),
    ...(reason ? { reason } : {}),
    ...(status !== undefined ? { httpStatus: status } : {}),
    ...(cat ? { category: cat } : {}),
  };
}

/**
 * Worker side: copy only closed diagnostic fields from a provider error. The
 * add-on's own error carries code/evidence/reason/httpStatus/category; anything
 * outside the closed sets is dropped before it can cross the RPC boundary.
 */
export function environmentExecuteErrorData(error: unknown): {
  schema: string; diagnostic: PluginEnvironmentExecuteErrorDiagnostic;
} | undefined {
  for (let current = error, depth = 0; current && typeof current === "object" && depth < 5;
    current = field(current, "cause"), depth++) {
    const code = field(current, "code") ?? field(current, "errorCode");
    if (code !== ENVIRONMENT_EXECUTE_ERROR_CODE) continue;
    const diagnostic = sanitize({
      errorCode: code,
      evidence: field(current, "evidence"),
      reason: field(current, "reason"),
      httpStatus: field(current, "httpStatus"),
      category: field(current, "category"),
    });
    return diagnostic ? { schema: SCHEMA, diagnostic } : undefined;
  }
  return undefined;
}

/** Host side: revalidate the envelope after the worker RPC, including causes. */
export function readEnvironmentExecuteErrorDiagnostic(error: unknown): PluginEnvironmentExecuteErrorDiagnostic | null {
  for (let current = error, depth = 0; current && typeof current === "object" && depth < 5;
    current = field(current, "cause"), depth++) {
    const data = field(current, "data");
    if (field(data, "schema") !== SCHEMA) continue;
    const diagnostic = sanitize(field(data, "diagnostic"));
    if (diagnostic) return diagnostic;
  }
  return null;
}
