import { z } from "zod";

/**
 * Server-side client for the gateway sign-in relay v1 contract.
 *
 * All calls carry the narrow relay bearer token (never the gateway management
 * key). Shapes are the relay's v1 shapes exactly:
 *
 *   POST {baseUrl}/signin/v1/attempts
 *     request  { provider: "claude" | "codex", expect_email: "devNN@domain" }
 *     201      { attempt_id, provider, expires_at, link }
 *
 *   POST {baseUrl}/signin/v1/attempts/{attemptId}/code
 *     request  { code }
 *     202      { state: "exchanging" }
 *
 *   GET {baseUrl}/signin/v1/attempts/{attemptId}
 *     200      { state: "pending" | "exchanging" | "saved" | "mismatch" | "error" | "expired",
 *                saved_email?, credential_name?, error_code? }
 *
 *   POST {baseUrl}/signin/v1/attempts/{attemptId}/verify
 *     200      { verdict: "pass" | "fail", model, http_status }
 *
 *   DELETE {baseUrl}/signin/v1/attempts/{attemptId}
 *     204
 *
 * Relay errors are JSON { error, message } with status codes 400, 401, 404,
 * 409, 410 or 502. This client preserves the status and the short error code,
 * and never puts a request body, response body, bearer token, URL or relay
 * message into an Error.
 */
export type GatewayRelayProvider = "claude" | "codex";
export type GatewayRelayState =
  | "pending"
  | "exchanging"
  | "saved"
  | "mismatch"
  | "error"
  | "expired";

export interface GatewayRelayStartInput {
  provider: GatewayRelayProvider;
  expectEmail: string;
}

export interface GatewayRelayStartResult {
  attemptId: string;
  provider: GatewayRelayProvider;
  expiresAt: string;
  link: string;
}

export interface GatewayRelayStatusResult {
  state: GatewayRelayState;
  savedEmail?: string;
  credentialName?: string;
  errorCode?: string;
}

export interface GatewayRelayVerifyResult {
  verdict: "pass" | "fail";
  model: string;
  httpStatus: number;
}

export interface GatewayRelayClient {
  start(input: GatewayRelayStartInput): Promise<GatewayRelayStartResult>;
  submitCode(attemptId: string, code: string): Promise<void>;
  status(attemptId: string): Promise<GatewayRelayStatusResult>;
  verify(attemptId: string): Promise<GatewayRelayVerifyResult>;
  cancel(attemptId: string): Promise<void>;
}

export type GatewayRelayErrorCode =
  | "gateway_relay_unavailable"
  | "gateway_relay_timeout"
  | "gateway_relay_invalid_response";

export class GatewayRelayError extends Error {
  /** The relay failure's stable code: a GatewayRelayErrorCode, or the relay's own error name. */
  readonly code: GatewayRelayErrorCode | string;
  readonly status: number | undefined;
  readonly relayError: string | undefined;

  constructor(code: GatewayRelayErrorCode | string, status?: number, relayError?: string) {
    super(code);
    this.name = "GatewayRelayError";
    this.code = code;
    this.status = status;
    this.relayError = relayError;
  }
}

const startResponseSchema = z.object({
  attempt_id: z.string().min(1).max(256),
  provider: z.enum(["claude", "codex"]),
  expires_at: z.string().max(64),
  link: z.string().min(1).max(8192),
});

const codeResponseSchema = z.object({
  state: z.literal("exchanging"),
});

const statusResponseSchema = z.object({
  state: z.enum(["pending", "exchanging", "saved", "mismatch", "error", "expired"]),
  saved_email: z.string().max(320).optional(),
  credential_name: z.string().max(512).optional(),
  error_code: z.string().max(128).optional(),
});

const verifyResponseSchema = z.object({
  verdict: z.enum(["pass", "fail"]),
  model: z.string().max(256),
  http_status: z.number().int(),
});

const START_TIMEOUT_MS = 10_000;
const SUBMIT_TIMEOUT_MS = 10_000;
const STATUS_TIMEOUT_MS = 10_000;
const VERIFY_TIMEOUT_MS = 30_000;
const CANCEL_TIMEOUT_MS = 10_000;

function relayErrorForStatus(status: number): string {
  switch (status) {
    case 400:
      return "bad_request";
    case 401:
      return "unauthorized";
    case 404:
      return "not_found";
    case 409:
      return "conflict";
    case 410:
      return "expired";
    case 502:
      return "upstream";
    default:
      return "gateway_relay_rejected";
  }
}

const SAFE_RELAY_ERROR = /^[a-z][a-z0-9_]{0,63}$/;

export function createGatewayRelayClient(options: {
  baseUrl: string;
  token: string;
  fetchImpl?: typeof fetch;
}): GatewayRelayClient {
  const baseUrl = options.baseUrl.replace(/\/+$/, "");
  const fetchImpl = options.fetchImpl ?? fetch;

  async function request(
    method: "GET" | "POST" | "DELETE",
    path: string,
    timeoutMs: number,
    body?: unknown,
  ): Promise<{ status: number; json: unknown }> {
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
      let relayError = relayErrorForStatus(response.status);
      try {
        const text = await response.text();
        if (text && text.length <= 8192) {
          const parsed: unknown = JSON.parse(text);
          if (
            parsed &&
            typeof parsed === "object" &&
            typeof (parsed as { error?: unknown }).error === "string" &&
            SAFE_RELAY_ERROR.test((parsed as { error: string }).error)
          ) {
            relayError = (parsed as { error: string }).error;
          }
        }
      } catch {
        // Keep the status-derived code; never surface response text.
      }
      throw new GatewayRelayError(relayError, response.status, relayError);
    }

    if (method === "DELETE" || response.status === 204) {
      await response.body?.cancel().catch(() => undefined);
      return { status: response.status, json: undefined };
    }

    let text = "";
    try {
      text = await response.text();
    } catch {
      throw new GatewayRelayError("gateway_relay_invalid_response", response.status);
    }
    if (!text) return { status: response.status, json: undefined };
    try {
      return { status: response.status, json: JSON.parse(text) as unknown };
    } catch {
      throw new GatewayRelayError("gateway_relay_invalid_response", response.status);
    }
  }

  return {
    async start(input) {
      const response = await request("POST", "/signin/v1/attempts", START_TIMEOUT_MS, {
        provider: input.provider,
        expect_email: input.expectEmail,
      });
      const parsed = startResponseSchema.safeParse(response.json);
      if (!parsed.success) {
        throw new GatewayRelayError("gateway_relay_invalid_response", response.status);
      }
      return {
        attemptId: parsed.data.attempt_id,
        provider: parsed.data.provider,
        expiresAt: parsed.data.expires_at,
        link: parsed.data.link,
      };
    },

    async submitCode(attemptId, code) {
      const response = await request(
        "POST",
        `/signin/v1/attempts/${encodeURIComponent(attemptId)}/code`,
        SUBMIT_TIMEOUT_MS,
        { code },
      );
      if (response.json !== undefined) {
        const parsed = codeResponseSchema.safeParse(response.json);
        if (!parsed.success) {
          throw new GatewayRelayError("gateway_relay_invalid_response", response.status);
        }
      }
    },

    async status(attemptId) {
      const response = await request(
        "GET",
        `/signin/v1/attempts/${encodeURIComponent(attemptId)}`,
        STATUS_TIMEOUT_MS,
      );
      const parsed = statusResponseSchema.safeParse(response.json);
      if (!parsed.success) {
        throw new GatewayRelayError("gateway_relay_invalid_response", response.status);
      }
      const result: GatewayRelayStatusResult = { state: parsed.data.state };
      if (parsed.data.saved_email !== undefined) result.savedEmail = parsed.data.saved_email;
      if (parsed.data.credential_name !== undefined) result.credentialName = parsed.data.credential_name;
      if (parsed.data.error_code !== undefined) result.errorCode = parsed.data.error_code;
      return result;
    },

    async verify(attemptId) {
      const response = await request(
        "POST",
        `/signin/v1/attempts/${encodeURIComponent(attemptId)}/verify`,
        VERIFY_TIMEOUT_MS,
      );
      const parsed = verifyResponseSchema.safeParse(response.json);
      if (!parsed.success) {
        throw new GatewayRelayError("gateway_relay_invalid_response", response.status);
      }
      return {
        verdict: parsed.data.verdict,
        model: parsed.data.model,
        httpStatus: parsed.data.http_status,
      };
    },

    async cancel(attemptId) {
      await request(
        "DELETE",
        `/signin/v1/attempts/${encodeURIComponent(attemptId)}`,
        CANCEL_TIMEOUT_MS,
      );
    },
  };
}
