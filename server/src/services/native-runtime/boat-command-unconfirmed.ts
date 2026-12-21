import {
  ENVIRONMENT_EXECUTE_CATEGORY_PATTERN,
  ENVIRONMENT_EXECUTE_EVIDENCE,
  ENVIRONMENT_EXECUTE_REASONS,
  readEnvironmentExecuteErrorDiagnostic,
  type EnvironmentExecuteEvidence,
  type EnvironmentExecuteReason,
} from "@paperclipai/plugin-sdk";

export type BoatCommandEvidence = EnvironmentExecuteEvidence;

export interface BoatCommandUnconfirmedDetail {
  evidence: BoatCommandEvidence;
  reason?: EnvironmentExecuteReason;
  httpStatus?: number;
  category?: string;
  archived: boolean;
}

const REASON_PATTERN = ENVIRONMENT_EXECUTE_REASONS.join("|");
const EVIDENCE_PATTERN = ENVIRONMENT_EXECUTE_EVIDENCE.join("|");
const CATEGORY_PATTERN = ENVIRONMENT_EXECUTE_CATEGORY_PATTERN.source.slice(1, -1);
const DETAIL_TOKEN = `(?:; (?:reason=(?:${REASON_PATTERN})|httpStatus=(?:[45][0-9]{2})|category=${CATEGORY_PATTERN}))*`;

/** The Base message plus only the closed detail fields the server knows how to render. */
export const BOAT_COMMAND_UNCONFIRMED = new RegExp(
  `^Boat command result_unconfirmed, evidence=(${EVIDENCE_PATTERN}) \\(possibly ran${DETAIL_TOKEN}\\)\\.(?: Boat box archived\\.)?$`,
);

const MESSAGE_BASE = new RegExp(
  `^Boat command result_unconfirmed, evidence=(${EVIDENCE_PATTERN}) \\(possibly ran((?:; [^()]*)?)\\)\\.( Boat box archived\\.)?$`,
);

function parseMessage(message: string): BoatCommandUnconfirmedDetail | null {
  const match = MESSAGE_BASE.exec(message);
  if (!match) return null;
  const evidence = match[1] as BoatCommandEvidence;
  const detail: BoatCommandUnconfirmedDetail = { evidence, archived: match[3] !== undefined };
  for (const token of match[2].split("; ").slice(1)) {
    if (token.startsWith("reason=")) {
      const value = token.slice("reason=".length);
      if (ENVIRONMENT_EXECUTE_REASONS.includes(value as EnvironmentExecuteReason)) detail.reason = value as EnvironmentExecuteReason;
    } else if (token.startsWith("httpStatus=")) {
      const value = Number(token.slice("httpStatus=".length));
      if (Number.isInteger(value) && value >= 400 && value <= 599) detail.httpStatus = value;
    } else if (token.startsWith("category=")) {
      const value = token.slice("category=".length);
      if (ENVIRONMENT_EXECUTE_CATEGORY_PATTERN.test(value)) detail.category = value;
    }
  }
  return detail;
}

/**
 * The Boat add-on's evidence when it could not confirm a command's result, or
 * null for any other failure. The plug-in RPC carries the closed diagnostic in
 * error data; the message prefix keeps the original match for older workers.
 */
export function boatCommandUnconfirmedDetail(error: unknown): BoatCommandUnconfirmedDetail | null {
  if (!(error instanceof Error) || !BOAT_COMMAND_UNCONFIRMED.test(error.message)) return null;
  const fromMessage = parseMessage(error.message);
  if (!fromMessage) return null;
  const fromData = readEnvironmentExecuteErrorDiagnostic(error);
  if (!fromData) return fromMessage;
  return {
    evidence: fromMessage.evidence,
    reason: fromData.reason ?? fromMessage.reason,
    httpStatus: typeof fromData.httpStatus === "number" ? fromData.httpStatus : fromMessage.httpStatus,
    category: fromData.category ?? fromMessage.category,
    archived: fromMessage.archived,
  };
}

export function boatCommandUnconfirmedEvidence(error: unknown): BoatCommandEvidence | null {
  return boatCommandUnconfirmedDetail(error)?.evidence ?? null;
}

/** The runner supervision re-check accepts only the unarchived unknown-evidence case. */
export function isBoatCommandUnconfirmedForRunnerSupervision(error: unknown): boolean {
  const detail = boatCommandUnconfirmedDetail(error);
  return detail?.evidence === "unknown" && !detail.archived;
}

function detailSuffix(detail: BoatCommandUnconfirmedDetail): string {
  const tokens: string[] = [];
  if (detail.reason && ENVIRONMENT_EXECUTE_REASONS.includes(detail.reason)) tokens.push(`reason=${detail.reason}`);
  if (typeof detail.httpStatus === "number" && Number.isInteger(detail.httpStatus)
    && detail.httpStatus >= 400 && detail.httpStatus <= 599) tokens.push(`httpStatus=${detail.httpStatus}`);
  if (detail.category && ENVIRONMENT_EXECUTE_CATEGORY_PATTERN.test(detail.category)) tokens.push(`category=${detail.category}`);
  return tokens.length ? `; ${tokens.join("; ")}` : "";
}

/**
 * Turn the plugin error into the run-visible message by adding only closed
 * fields. The original prefix is kept and free text is never appended.
 */
export function annotateBoatCommandUnconfirmedError<T>(error: T): T {
  if (!(error instanceof Error)) return error;
  const detail = boatCommandUnconfirmedDetail(error);
  if (!detail) return error;
  const suffix = detailSuffix(detail);
  const message = `Boat command result_unconfirmed, evidence=${detail.evidence} (possibly ran${suffix}).`
    + (detail.archived ? " Boat box archived." : "");
  if (message === error.message) return error;
  const originalMessage = error.message;
  try {
    error.message = message;
    if (error.stack) error.stack = error.stack.split(originalMessage).join(message);
    return error;
  } catch {
    const replacement = new Error(message, { cause: error });
    replacement.name = error.name;
    replacement.stack = error.stack ? error.stack.split(originalMessage).join(message) : `${error.name}: ${message}`;
    return replacement as T;
  }
}
