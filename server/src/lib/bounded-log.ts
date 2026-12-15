/** Bounded log diagnostics for an error whose text may hold private data.
 *
 * A database error's message embeds its query's bound values, and its own
 * fields carry them again; a stored result bound into an update can hold
 * private comment text. These helpers keep only an error's class name and its
 * program-defined code, never its message, fields or cause. */

/** An error that defines this method is logged by what it returns, not by its
 * message, fields or cause. The full error stays on the object for callers. */
export const BOUNDED_LOG_FIELDS = Symbol.for("paperclip.boundedLogFields");

const CLASS_NAME = /^[A-Za-z_$][A-Za-z0-9_$]{0,63}$/;
const ERROR_CODE = /^[A-Za-z0-9_]{1,64}$/;

function boundedCode(value: unknown): string | undefined {
  if (!value || typeof value !== "object") return undefined;
  const { code, details } = value as { code?: unknown; details?: { code?: unknown } };
  const detailCode = details && typeof details === "object" ? details.code : undefined;
  return [detailCode, code].find((candidate): candidate is string => typeof candidate === "string" && ERROR_CODE.test(candidate));
}

/** The class name and code of an error, and of the error it wraps (a database
 * driver error under a query error, say). Nothing else of either is read. */
export function boundedErrorFields(error: unknown): { errorClass: string; errorCode?: string } {
  const name = error && typeof error === "object" ? (error as { constructor?: { name?: unknown } }).constructor?.name : undefined;
  const errorClass = typeof name === "string" && CLASS_NAME.test(name) ? name : typeof error;
  const cause = error && typeof error === "object" ? (error as { cause?: unknown }).cause : undefined;
  const errorCode = boundedCode(error) ?? boundedCode(cause);
  return { errorClass, ...(errorCode ? { errorCode } : {}) };
}

type BoundedLogError = { [BOUNDED_LOG_FIELDS](): Record<string, unknown> };

const isBounded = (value: unknown): value is BoundedLogError =>
  !!value && typeof (value as Partial<BoundedLogError>)[BOUNDED_LOG_FIELDS] === "function";

/** The logger's error serializer: bounded fields for an error that defines
 * them, the standard serialization for any other. The request logger hands it
 * the standard serialization, whose `raw` is the error itself.
 *
 * `standard` is not bounded. The server passes pino's standard error serializer
 * (pino.stdSerializers.err), which keeps the message and stack with their causes
 * and copies every own enumerable field of the error. That is the logging every
 * error without bounded fields has always had; only errors that define
 * BOUNDED_LOG_FIELDS are kept to bounded fields. */
export function boundedErrorSerializer(standard: (error: any) => unknown) {
  return (error: unknown) => {
    const raw = error && typeof error === "object" ? (error as { raw?: unknown }).raw : undefined;
    if (isBounded(raw)) return raw[BOUNDED_LOG_FIELDS]();
    if (isBounded(error)) return error[BOUNDED_LOG_FIELDS]();
    // pino-http hands over a plain object whose `raw` is the original Error and
    // which is already serialized; anything else, including an error that merely
    // has its own `raw` field, gets the standard serialization, with its message,
    // stack and own enumerable fields.
    return raw instanceof Error && !(error instanceof Error) ? error : standard(error);
  };
}
