import { z } from "zod";

/**
 * Server-side client for the gateway sign-in relay.
 *
 * Relay contract shapes (JSON, bearer-authenticated with the narrow relay token,
 * never the gateway management key):
 *
 *   POST {baseUrl}/v1/sign-in/attempts
 *     request  { sessionId, provider: "anthropic" | "openai", account: "devNN" }
 *     response { authorizationUrl?: string, userCode?: string, expiresAt?: ISO string }
 *
 *   POST {baseUrl}/v1/sign-in/attempts/{sessionId}/code
 *     request  { code }
 *     response 200/202 (body ignored)
 *
 *   GET {baseUrl}/v1/sign-in/attempts/{sessionId}
 *     response { status: "waiting" | "checking" | "verified" | "failed",
 *                email?: string, inferenceOk?: boolean }
 *
 *   POST {baseUrl}/v1/sign-in/attempts/{sessionId}/verify
 *     response { inferenceOk: boolean, email?: string }
 *
 * Error responses are never surfaced beyond a fixed local code. The client
 * never includes a request body, response body, bearer token or URL in an
 * error message.
 */
export type GatewayRelayQuery = "waiting" | "checking" | "verified" | "failed";

export interface GatewayRelayStartInput {
  sessionId: string;
  provider: "anthropic" | "openai";
  account: string;
}

export interface GatewayRelayStartResult {
  authorizationUrl?: string;
  userCode?: string;
  expiresAt?: string;
}

export interface GatewayRelayStatusResult {
  status: GatewayRelayQuery;
  email?: string;
  inferenceOk?: boolean;
}

export interface GatewayRelayVerifyResult {
  inferenceOk: boolean;
  email?: string;
}

export interface GatewayRelayClient {
  start(input: GatewayRelayStartInput): Promise<GatewayRelayStartResult>;
  submitCode(sessionId: string, code: string): Promise<void>;
  status(sessionId: string): Promise<GatewayRelayStatusResult>;
  verify(sessionId: string): Promise<GatewayRelayVerifyResult>;
}

export type GatewayRelayErrorCode =
  | "gateway_relay_unavailable"
  | "gateway_relay_timeout"
  | "gateway_relay_rejected"
  | "gateway_relay_invalid_response";

export class GatewayRelayError extends Error {
  constructor(readonly code: GatewayRelayErrorCode) {
    super(code);
    this.name = "GatewayRelayError";
  }
}

const startResponseSchema = z.object({
  authorizationUrl: z.string().max(8192).optional(),
  userCode: z.string().max(512).optional(),
  expiresAt: z.string().max(64).optional(),
});
const statusResponseSchema = z.object({
  status: z.enum(["waiting", "checking", "verified", "failed"]),
  email: z.string().max(320).optional(),
  inferenceOk: z.boolean().optional(),
});
const verifyResponseSchema = z.object({
  inferenceOk: z.boolean(),
  email: z.string().max(320).optional(),
});

const START_TIMEOUT_MS = 10_000;
const SUBMIT_TIMEOUT_MS = 10_000;
const STATUS_TIMEOUT_MS = 10_000;
const VERIFY_TIMEOUT_MS = 30_000;

export function createGatewayRelayClient(options: {
  baseUrl: string;
  token: string;
  fetchImpl?: typeof fetch;
}): GatewayRelayClient {
  const baseUrl = options.baseUrl.replace(/\/+$/, "");
  const fetchImpl = options.fetchImpl ?? fetch;

  async function request(
    method: "GET" | "POST",
    path: string,
    timeoutMs: number,
    body?: unknown,
  ): Promise<unknown> {
    let response: Response;
    try {
      response = await fetchImpl(`${baseUrl}${path}`, {
        method,
        headers: {
          Accept: "application/json",
          Authorization: `Bearer ${options.token}`,
          ...(body === undefined ? {} : { "Content-Type": "application/json" }),
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        signal: AbortSignal.timeout(timeoutMs),
        redirect: "error",
      });
    } catch (error) {
      const name = error instanceof Error ? error.name : "";
      throw new GatewayRelayError(
        name === "TimeoutError" || name === "AbortError"
          ? "gateway_relay_timeout"
          : "gateway_relay_unavailable",
      );
    }
    if (!response.ok) {
      await response.body?.cancel().catch(() => undefined);
      throw new GatewayRelayError("gateway_relay_rejected");
    }
    if (method === "POST" && path.endsWith("/code")) {
      await response.body?.cancel().catch(() => undefined);
      return undefined;
    }
    let parsed: unknown;
    try {
      parsed = await response.json();
    } catch {
      throw new GatewayRelayError("gateway_relay_invalid_response");
    }
    return parsed;
  }

  return {
    async start(input) {
      const raw = await request("POST", "/v1/sign-in/attempts", START_TIMEOUT_MS, input);
      const parsed = startResponseSchema.safeParse(raw);
      if (!parsed.success) throw new GatewayRelayError("gateway_relay_invalid_response");
      const result: GatewayRelayStartResult = {};
      if (parsed.data.authorizationUrl !== undefined) result.authorizationUrl = parsed.data.authorizationUrl;
      if (parsed.data.userCode !== undefined) result.userCode = parsed.data.userCode;
      if (parsed.data.expiresAt !== undefined) result.expiresAt = parsed.data.expiresAt;
      return result;
    },
    async submitCode(sessionId, code) {
      await request(
        "POST",
        `/v1/sign-in/attempts/${encodeURIComponent(sessionId)}/code`,
        SUBMIT_TIMEOUT_MS,
        { code },
      );
    },
    async status(sessionId) {
      const raw = await request(
        "GET",
        `/v1/sign-in/attempts/${encodeURIComponent(sessionId)}`,
        STATUS_TIMEOUT_MS,
      );
      const parsed = statusResponseSchema.safeParse(raw);
      if (!parsed.success) throw new GatewayRelayError("gateway_relay_invalid_response");
      const result: GatewayRelayStatusResult = { status: parsed.data.status };
      if (parsed.data.email !== undefined) result.email = parsed.data.email;
      if (parsed.data.inferenceOk !== undefined) result.inferenceOk = parsed.data.inferenceOk;
      return result;
    },
    async verify(sessionId) {
      const raw = await request(
        "POST",
        `/v1/sign-in/attempts/${encodeURIComponent(sessionId)}/verify`,
        VERIFY_TIMEOUT_MS,
      );
      const parsed = verifyResponseSchema.safeParse(raw);
      if (!parsed.success) throw new GatewayRelayError("gateway_relay_invalid_response");
      const result: GatewayRelayVerifyResult = { inferenceOk: parsed.data.inferenceOk };
      if (parsed.data.email !== undefined) result.email = parsed.data.email;
      return result;
    },
  };
}
