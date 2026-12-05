import { redactSensitiveText } from "../../redaction.js";

const MAX_CAUSE_DEPTH = 8;
const MAX_REASON_CHARS = 240;
const DIAGNOSTIC_CODE = /^[A-Za-z0-9][A-Za-z0-9_]{0,80}$/;

export interface ReattachPreparationFailure {
  failureCode: string;
  errorName: string;
  reason: string;
  preparationStep?: string;
}

function field(value: unknown, key: string): unknown {
  if (value === null || (typeof value !== "object" && typeof value !== "function")) return undefined;
  // Diagnostic access must not replace the original failure if a thrown object
  // has an accessor that itself throws.
  try { return (value as Record<string, unknown>)[key]; }
  catch { return undefined; }
}

function diagnosticCode(value: unknown): string | undefined {
  return typeof value === "string" && DIAGNOSTIC_CODE.test(value)
    && redactSensitiveText(value) === value ? value : undefined;
}

function messageSummary(value: unknown): string | undefined {
  if (typeof value !== "string" || !value.trim()) return undefined;
  // Redact BEFORE truncating, so a cut cannot leave half a credential behind.
  // Only the first diagnostic line is eligible: never serialize the error,
  // stack, query parameters, request/response body, or its other properties.
  const summary = redactSensitiveText(value).split(/[\r\n\u2028\u2029]/, 1)[0]!
    .replace(/\b(body|payload|params|parameters?|query|sql)\s*[:=][\s\S]*/gi, "$1: [redacted details]")
    .replace(/[\[{<"'`][\s\S]*/g, "[redacted details]")
    // Locations can contain opaque tokens not recognized as named credentials.
    // Omit the whole URL/path, not just recognized query-string credentials.
    .replace(/\S*[\\/]\S*/g, "[redacted location]")
    .replace(/[\u0000-\u001f\u007f]/g, " ")
    .replace(/\s+/g, " ").trim();
  return summary || undefined;
}

/** Safe, bounded diagnostics shared by the run event and the server log. */
export function describeReattachPreparationFailure(
  error: unknown,
  preparationStep?: string,
): ReattachPreparationFailure {
  let failureCode: string | undefined;
  const summaries: string[] = [];
  const seen = new Set<unknown>();
  let current = error;
  for (let depth = 0; depth < MAX_CAUSE_DEPTH && current != null && !seen.has(current); depth++) {
    seen.add(current);
    // SQLSTATEs such as 55P03 and 57014 are codes too; do not require a letter.
    failureCode ??= diagnosticCode(field(current, "code"));
    const message = messageSummary(typeof current === "string" ? current : field(current, "message"));
    const configuration = field(field(current, "resultJson"), "configurationIncomplete");
    const configurationReason = field(configuration, "reason");
    // These two domain reasons deliberately share configuration_incomplete.
    const domainReason = configurationReason === "secret_binding_missing" || configurationReason === "skill_unavailable"
      ? configurationReason : undefined;
    if (message || domainReason) summaries.push([domainReason, message].filter(Boolean).join(": "));
    current = field(current, "cause");
  }
  const errorName = diagnosticCode(field(field(error, "constructor"), "name")) ?? "UnknownError";
  // Put the deepest cause first so a generic wrapper cannot truncate it away.
  const reason = [...new Set(summaries.reverse())].join("; ").slice(0, MAX_REASON_CHARS)
    || "Preparation failed without an error message";
  return {
    failureCode: failureCode ?? "uncoded_error",
    errorName,
    reason,
    ...(preparationStep ? { preparationStep } : {}),
  };
}
