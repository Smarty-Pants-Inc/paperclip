import { Worker } from "node:worker_threads";
import { SecretProviderClientError } from "../types.js";
import { readOnePasswordProviderToken } from "../onepassword-token.js";
import type {
  OnePasswordHealthResult,
  OnePasswordListResult,
  OnePasswordOperationInput,
  OnePasswordResolveResult,
  OnePasswordSafeCode,
  OnePasswordVerifyResult,
} from "./operations.js";
import { ONEPASSWORD_PROVIDER_RESULT_LIMIT_BYTES, type OnePasswordWorkerMessage } from "./worker-result.js";

/** The provider worker's deadline. */
export const ONEPASSWORD_PROVIDER_DEADLINE_MS = 30_000;

/** The fixed, safe message of each code. No text of the SDK or of 1Password is ever shown. */
export const ONEPASSWORD_SAFE_MESSAGES: Record<OnePasswordSafeCode, string> = {
  not_found: "The 1Password vault, item, section or field was not found.",
  invalid_request: "The 1Password reference is not valid. Use the vault, item, section and field ids.",
  throttled: "1Password's request limit was reached. Try again later.",
  access_denied: "1Password denied this read. Check the provider's service account and its vault access.",
  provider_unavailable: "1Password could not complete this read.",
};

export function onePasswordProviderError(code: OnePasswordSafeCode, operation: string, message?: string) {
  return new SecretProviderClientError({
    code,
    provider: "onepassword",
    operation,
    message: message ?? ONEPASSWORD_SAFE_MESSAGES[code],
  });
}

function toSafeCode(code: string): OnePasswordSafeCode {
  switch (code) {
    case "not_found":
    case "invalid_request":
    case "throttled":
    case "access_denied":
    case "provider_unavailable":
      return code;
    default:
      // `result_too_large`, `result_holds_token` and anything unknown.
      return "provider_unavailable";
  }
}

type ResultFor<T extends OnePasswordOperationInput["operation"]> =
  T extends "provider_verify" ? OnePasswordVerifyResult
    : T extends "provider_resolve" ? OnePasswordResolveResult
      : T extends "provider_list" ? OnePasswordListResult
        : OnePasswordHealthResult;

function startWorker(token: string, input: OnePasswordOperationInput): Worker {
  const source = import.meta.url.endsWith(".ts");
  const url = new URL(source ? "./worker.ts" : "./worker.js", import.meta.url);
  const workerData = { token, input };
  // An empty environment: the worker cannot read the server's settings, only what it is handed.
  return source
    ? new Worker(
      `import(${JSON.stringify(import.meta.resolve("tsx/esm/api"))}).then(({tsImport}) => tsImport(${JSON.stringify(url.href)}, ${JSON.stringify(import.meta.url)}));`,
      { eval: true, workerData, env: {}, execArgv: [], stdout: true, stderr: true },
    )
    : new Worker(url, { workerData, env: {}, execArgv: [], stdout: true, stderr: true });
}

/**
 * Runs one provider operation in its own isolated worker and returns its result. Every failure throws a
 * `SecretProviderClientError` with a safe code and a fixed message.
 */
export async function callOnePasswordProviderWorker<T extends OnePasswordOperationInput>(
  input: T,
  options: { timeoutMs?: number; signal?: AbortSignal } = {},
): Promise<ResultFor<T["operation"]>> {
  // The server's own copy: the token is no longer in the server's environment, so no child process inherits it.
  const token = readOnePasswordProviderToken();
  if (!token) throw onePasswordProviderError("provider_unavailable", input.operation);
  if (options.signal?.aborted) throw onePasswordProviderError("provider_unavailable", input.operation);
  const worker = startWorker(token, input);
  worker.stdout.resume();
  worker.stderr.resume();
  let abort: (() => void) | undefined;
  try {
    const message = await new Promise<OnePasswordWorkerMessage>((resolve, reject) => {
      const timeoutMs = Math.max(1, Math.min(options.timeoutMs ?? ONEPASSWORD_PROVIDER_DEADLINE_MS, ONEPASSWORD_PROVIDER_DEADLINE_MS));
      const fail = () => reject(onePasswordProviderError("provider_unavailable", input.operation));
      const timer = setTimeout(fail, timeoutMs);
      abort = () => { clearTimeout(timer); fail(); };
      options.signal?.addEventListener("abort", abort, { once: true });
      worker.once("message", (posted: OnePasswordWorkerMessage) => { clearTimeout(timer); resolve(posted); });
      worker.once("error", () => { clearTimeout(timer); fail(); });
      worker.once("exit", () => { clearTimeout(timer); fail(); });
    });
    if (!message || typeof message !== "object") throw onePasswordProviderError("provider_unavailable", input.operation);
    if (!message.ok) throw onePasswordProviderError(toSafeCode(message.code), input.operation);
    // Checked again on this side: the limit in bytes, and no token anywhere in the result. Refused, never altered.
    if (typeof message.json !== "string"
      || Buffer.byteLength(message.json, "utf8") > ONEPASSWORD_PROVIDER_RESULT_LIMIT_BYTES
      || message.json.includes(token)) {
      throw onePasswordProviderError("provider_unavailable", input.operation);
    }
    return JSON.parse(message.json) as ResultFor<T["operation"]>;
  } finally {
    if (abort) options.signal?.removeEventListener("abort", abort);
    await worker.terminate();
  }
}
