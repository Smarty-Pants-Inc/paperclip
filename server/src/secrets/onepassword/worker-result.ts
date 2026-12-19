import { onePasswordSafeCode, type OnePasswordSafeCode } from "./operations.js";

/** The provider worker's result limit: 1 MiB, counted in UTF-8 bytes of the serialized result. */
export const ONEPASSWORD_PROVIDER_RESULT_LIMIT_BYTES = 1024 * 1024;

/** Worker-only refusals. They reach the server as these codes and leave it as `provider_unavailable`. */
export type OnePasswordWorkerRefusal = "result_too_large" | "result_holds_token";

/** The one message a worker posts. A result is posted as its serialized text; it is never altered. */
export type OnePasswordWorkerMessage =
  | { ok: true; json: string }
  | { ok: false; code: OnePasswordSafeCode | OnePasswordWorkerRefusal };

/**
 * Serializes a successful result for the server. A result over the limit, or one that holds the token anywhere in
 * its text, is refused with a fixed code. Nothing is cut out or replaced: the server gets the result whole or not at all.
 */
export function encodeOnePasswordWorkerResult(result: unknown, token: string): OnePasswordWorkerMessage {
  let json: string;
  try {
    json = JSON.stringify(result ?? null);
  } catch {
    return { ok: false, code: "provider_unavailable" };
  }
  if (token && json.includes(token)) return { ok: false, code: "result_holds_token" };
  if (Buffer.byteLength(json, "utf8") > ONEPASSWORD_PROVIDER_RESULT_LIMIT_BYTES) return { ok: false, code: "result_too_large" };
  return { ok: true, json };
}

/** The message for a failure: a safe code only, never the error's text. */
export function encodeOnePasswordWorkerFailure(error: unknown): OnePasswordWorkerMessage {
  return { ok: false, code: onePasswordSafeCode(error) };
}
