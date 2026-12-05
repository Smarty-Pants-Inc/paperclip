import { createHash } from "node:crypto";
import { redactSensitiveText } from "../../redaction.js";
import type { createHeartbeatPreparationTiming } from "./preparation-timing.js";

const MAX_CAUSE_DEPTH = 8;
const DIAGNOSTIC_CODE = /^[A-Za-z0-9][A-Za-z0-9_]{0,80}$/;
type PreparationStep = Parameters<ReturnType<typeof createHeartbeatPreparationTiming>>[0] | "hand_back";

export interface ReattachPreparationFailure {
  failureCodes: string[];
  errorNames: string[];
  preparationStep: PreparationStep | "unknown";
  messageFingerprint: string;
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

/** Bounded identifiers only: never copy message prose, stack, paths or bodies. */
export function describeReattachPreparationFailure(
  error: unknown,
  preparationStep?: PreparationStep,
): ReattachPreparationFailure {
  const failureCodes: string[] = [];
  const errorNames: string[] = [];
  const seen = new Set<unknown>();
  let current = error;
  for (let depth = 0; depth < MAX_CAUSE_DEPTH && current != null && !seen.has(current); depth++) {
    seen.add(current);
    // Keep every usable code in outer-to-inner order, including SQLSTATEs.
    const code = diagnosticCode(field(current, "code"));
    if (code) failureCodes.push(code);
    errorNames.push(diagnosticCode(field(field(current, "constructor"), "name")) ?? "UnknownError");
    current = field(current, "cause");
  }
  const message = typeof error === "string" ? error : field(error, "message");
  return {
    failureCodes: failureCodes.length ? failureCodes : ["uncoded_error"],
    errorNames: errorNames.length ? errorNames : ["UnknownError"],
    preparationStep: preparationStep ?? "unknown",
    // Hash the original message, not redacted or truncated prose. Missing or
    // inaccessible messages use SHA-256 of the empty string; never stringify
    // an arbitrary thrown value or invoke its toString/toJSON.
    messageFingerprint: createHash("sha256").update(typeof message === "string" ? message : "").digest("hex").slice(0, 12),
  };
}
