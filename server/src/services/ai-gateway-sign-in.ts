import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { z } from "zod";
import {
  AI_GATEWAY_SIGN_IN_ACCOUNT_PATTERN,
  isUuidLike,
  type AiGatewaySignInProvider,
  type AiGatewaySignInStartResult,
  type AiGatewaySignInState,
  type AiGatewaySignInStatus,
} from "@paperclipai/shared";
import { aiGatewaySignInAttempts, type Db } from "@paperclipai/db";
import { badRequest, conflict, HttpError, notFound } from "../errors.js";
import { logActivity, type LogActivityInput } from "./activity-log.js";
import { secretService } from "./secrets.js";
import {
  createGatewayRelayClient,
  GatewayRelayError,
  type GatewayRelayClient,
} from "./ai-gateway-sign-in-relay.js";

export const AI_GATEWAY_ATTEMPT_TTL_MS = 30 * 60 * 1000;
const GATEWAY_RELAY_BASE_URL_ENV = "PAPERCLIP_AI_GATEWAY_RELAY_BASE_URL";
const GATEWAY_RELAY_TOKEN_ENV = "PAPERCLIP_AI_GATEWAY_RELAY_TOKEN";
const GATEWAY_RELAY_TOKEN_SECRET_ID_ENV = "PAPERCLIP_AI_GATEWAY_RELAY_TOKEN_SECRET_ID";
const GATEWAY_ALLOWED_ACCOUNTS_ENV = "PAPERCLIP_AI_GATEWAY_ALLOWED_ACCOUNTS";
const GATEWAY_MANAGEMENT_KEY_ENVS = [
  "PAPERCLIP_AI_GATEWAY_MANAGEMENT_KEY",
  "PAPERCLIP_GATEWAY_MANAGEMENT_KEY",
] as const;

export type GatewayRelayConfig = {
  /** Loopback or remote relay origin, e.g. http://127.0.0.1:4010. */
  baseUrl: string;
  /** Narrow relay sign-in token. Never the gateway management key. */
  token: string | null;
  /** Optional company secret reference holding the narrow relay token. */
  tokenSecretId: string | null;
};

export type GatewayAuditContext = Pick<
  LogActivityInput,
  "actorType" | "actorId" | "agentId" | "runId" | "agentApiKeyId" | "responsibleUserIdOverride" | "authorization"
>;

function nonEmpty(value: string | undefined): string | null {
  const trimmed = value?.trim();
  return trimmed ? trimmed : null;
}

function normalizeRelayBaseUrl(value: string | undefined): string | null {
  const raw = nonEmpty(value);
  if (!raw) return null;
  try {
    const url = new URL(raw);
    if (url.protocol !== "http:" && url.protocol !== "https:") return null;
    if (url.username || url.password || url.search || url.hash) return null;
    return url.toString().replace(/\/+$/, "");
  } catch {
    return null;
  }
}

function managementKeys(env: NodeJS.ProcessEnv): Set<string> {
  const keys = new Set<string>();
  for (const name of GATEWAY_MANAGEMENT_KEY_ENVS) {
    const value = nonEmpty(env[name]);
    if (value) keys.add(value);
  }
  return keys;
}

/**
 * Gateway sign-in relay configuration. It ships dark: absent base URL or
 * narrow token means unavailable, and the management key is never used as a
 * fallback credential.
 */
export function readGatewayRelayConfig(env: NodeJS.ProcessEnv = process.env): GatewayRelayConfig | null {
  const baseUrl = normalizeRelayBaseUrl(env[GATEWAY_RELAY_BASE_URL_ENV]);
  if (!baseUrl) return null;
  const literalToken = nonEmpty(env[GATEWAY_RELAY_TOKEN_ENV]);
  const tokenSecretId = nonEmpty(env[GATEWAY_RELAY_TOKEN_SECRET_ID_ENV]);
  const token = literalToken && !managementKeys(env).has(literalToken) ? literalToken : null;
  const secretId = token ? null : tokenSecretId;
  if (!token && !secretId) return null;
  return { baseUrl, token, tokenSecretId: secretId };
}

export function isGatewaySignInAvailable(env: NodeJS.ProcessEnv = process.env): boolean {
  return readGatewayRelayConfig(env) !== null;
}

const allowedAccountsSchema = z.record(
  z.string(),
  z.array(z.string().regex(AI_GATEWAY_SIGN_IN_ACCOUNT_PATTERN)).max(500),
);

/** Per-company allowlist read from PAPERCLIP_AI_GATEWAY_ALLOWED_ACCOUNTS JSON. */
export function gatewayAllowedAccounts(
  companyId: string,
  env: NodeJS.ProcessEnv = process.env,
): Set<string> {
  const raw = nonEmpty(env[GATEWAY_ALLOWED_ACCOUNTS_ENV]);
  if (!raw) return new Set();
  let decoded: unknown;
  try {
    decoded = JSON.parse(raw);
  } catch {
    return new Set();
  }
  const parsed = allowedAccountsSchema.safeParse(decoded);
  if (!parsed.success) return new Set();
  return new Set(parsed.data[companyId] ?? []);
}

export function gatewayAccountAllowed(account: string, allowed: ReadonlySet<string>): boolean {
  return AI_GATEWAY_SIGN_IN_ACCOUNT_PATTERN.test(account) && allowed.has(account);
}

/** The saved provider email must have exactly the requested devNN local part. */
export function gatewayEmailMatchesAccount(email: string, account: string): boolean {
  const normalized = email.trim().toLowerCase();
  const at = normalized.lastIndexOf("@");
  if (at <= 0 || at === normalized.length - 1) return false;
  return normalized.slice(0, at) === account.toLowerCase();
}

async function relayFor(db: Db, companyId: string): Promise<GatewayRelayClient | null> {
  const config = readGatewayRelayConfig();
  if (!config) return null;
  let token = config.token;
  if (!token && config.tokenSecretId) {
    try {
      token = await secretService(db).resolveSecretValue(
        companyId,
        config.tokenSecretId,
        "latest",
        {
          accessContext: {
            consumerType: "system",
            consumerId: "ai-gateway-sign-in",
            actorType: "system",
            actorId: null,
          },
        },
      );
    } catch {
      return null;
    }
  }
  if (!token || managementKeys(process.env).has(token)) return null;
  return createGatewayRelayClient({ baseUrl: config.baseUrl, token });
}

function relayErrorCode(error: unknown): string {
  return error instanceof GatewayRelayError ? error.code : "gateway_relay_unavailable";
}

function unavailableStartError(): HttpError {
  return new HttpError(503, "Gateway sign-in is temporarily unavailable", {
    code: "gateway_unavailable",
  });
}

function parseRelayExpiry(value: string | undefined, now: Date): Date {
  if (value) {
    const parsed = new Date(value);
    if (Number.isFinite(parsed.getTime()) && parsed.getTime() > now.getTime()) return parsed;
  }
  return new Date(now.getTime() + AI_GATEWAY_ATTEMPT_TTL_MS);
}

function presentState(
  status: AiGatewaySignInStatus,
  fields: {
    email?: string | null;
    emailMatches?: boolean | null;
    inferenceOk?: boolean | null;
    errorCode?: string | null;
  },
): AiGatewaySignInState {
  const state: AiGatewaySignInState = { status };
  if (fields.email) state.email = fields.email;
  if (typeof fields.emailMatches === "boolean") state.emailMatches = fields.emailMatches;
  if (typeof fields.inferenceOk === "boolean") state.inferenceOk = fields.inferenceOk;
  if (fields.errorCode) state.error = fields.errorCode;
  return state;
}

async function markFailed(
  db: Db,
  companyId: string,
  attempt: typeof aiGatewaySignInAttempts.$inferSelect,
  errorCode: string,
  audit: GatewayAuditContext,
  extra: { email?: string | null; emailMatches?: boolean | null; inferenceOk?: boolean | null } = {},
) {
  const now = new Date();
  const email = extra.email ?? attempt.email;
  const emailMatches = extra.emailMatches === undefined ? attempt.emailMatches : extra.emailMatches;
  const inferenceOk = extra.inferenceOk === undefined ? attempt.inferenceOk : extra.inferenceOk;
  await db
    .update(aiGatewaySignInAttempts)
    .set({
      status: "failed",
      email,
      emailMatches,
      inferenceOk,
      errorCode,
      finishedAt: now,
      updatedAt: now,
    })
    .where(and(
      eq(aiGatewaySignInAttempts.id, attempt.id),
      eq(aiGatewaySignInAttempts.companyId, companyId),
    ));
  await logActivity(db, {
    companyId,
    ...audit,
    action: "ai_connection.gateway_sign_in_failed",
    entityType: "ai_gateway_sign_in_attempt",
    entityId: attempt.id,
    details: { provider: attempt.provider, errorCode },
  });
  return presentState("failed", { email, emailMatches, inferenceOk, errorCode });
}

export function aiGatewaySignInService(db: Db) {
  async function loadAttempt(companyId: string, userId: string, sessionId: string) {
    if (!sessionId || !isUuidLike(sessionId)) throw notFound("Gateway sign-in attempt not found");
    const [attempt] = await db
      .select()
      .from(aiGatewaySignInAttempts)
      .where(and(
        eq(aiGatewaySignInAttempts.id, sessionId),
        eq(aiGatewaySignInAttempts.companyId, companyId),
        eq(aiGatewaySignInAttempts.startedByUserId, userId),
      ))
      .limit(1);
    if (!attempt) throw new HttpError(404, "Gateway sign-in attempt not found");
    return attempt;
  }

  return {
    availability(): { available: boolean } {
      return { available: isGatewaySignInAvailable() };
    },

    async start(input: {
      companyId: string;
      userId: string;
      provider: AiGatewaySignInProvider;
      account: string;
      audit: GatewayAuditContext;
    }): Promise<AiGatewaySignInStartResult> {
      const allowed = gatewayAllowedAccounts(input.companyId);
      if (!gatewayAccountAllowed(input.account, allowed)) {
        throw badRequest("Account must be an allowed devNN account.");
      }
      const relay = await relayFor(db, input.companyId);
      if (!relay) throw unavailableStartError();
      const sessionId = randomUUID();
      let relayStart;
      try {
        relayStart = await relay.start({
          sessionId,
          provider: input.provider,
          account: input.account,
        });
      } catch (error) {
        throw new HttpError(503, "Gateway sign-in is temporarily unavailable", {
          code: relayErrorCode(error),
        });
      }
      const now = new Date();
      const expiresAt = parseRelayExpiry(relayStart.expiresAt, now);
      await db.insert(aiGatewaySignInAttempts).values({
        id: sessionId,
        companyId: input.companyId,
        startedByUserId: input.userId,
        provider: input.provider,
        account: input.account,
        status: "waiting",
        expiresAt,
        createdAt: now,
        updatedAt: now,
      });
      await logActivity(db, {
        companyId: input.companyId,
        ...input.audit,
        action: "ai_connection.gateway_sign_in_started",
        entityType: "ai_gateway_sign_in_attempt",
        entityId: sessionId,
        details: { provider: input.provider },
      });
      const result: AiGatewaySignInStartResult = {
        sessionId,
        expiresAt: expiresAt.toISOString(),
      };
      if (relayStart.authorizationUrl !== undefined) result.authorizationUrl = relayStart.authorizationUrl;
      if (relayStart.userCode !== undefined) result.userCode = relayStart.userCode;
      return result;
    },

    async submitCode(input: {
      companyId: string;
      userId: string;
      sessionId: string;
      code: string;
      audit: GatewayAuditContext;
    }): Promise<void> {
      const attempt = await loadAttempt(input.companyId, input.userId, input.sessionId);
      if (attempt.provider !== "anthropic") {
        throw badRequest("Code submission is only available for Claude gateway sign-ins.");
      }
      if (attempt.status === "failed" || attempt.status === "verified" || attempt.status === "cancelled") {
        throw conflict("This sign-in attempt is no longer waiting for a code.");
      }
      if (attempt.expiresAt.getTime() <= Date.now()) {
        await markFailed(db, input.companyId, attempt, "expired", input.audit);
        throw conflict("This sign-in attempt has expired.");
      }
      if (
        input.code.length < 1 ||
        input.code.length > 4096 ||
        !/^[\x21-\x7E]+$/u.test(input.code)
      ) {
        throw badRequest("Enter the sign-in code.");
      }
      const relay = await relayFor(db, input.companyId);
      if (!relay) throw unavailableStartError();
      try {
        await relay.submitCode(attempt.id, input.code);
      } catch (error) {
        throw new HttpError(503, "Gateway sign-in is temporarily unavailable", {
          code: relayErrorCode(error),
        });
      }
      await db
        .update(aiGatewaySignInAttempts)
        .set({ status: "checking", updatedAt: new Date() })
        .where(and(
          eq(aiGatewaySignInAttempts.id, attempt.id),
          eq(aiGatewaySignInAttempts.companyId, input.companyId),
        ));
      await logActivity(db, {
        companyId: input.companyId,
        ...input.audit,
        action: "ai_connection.gateway_sign_in_code_submitted",
        entityType: "ai_gateway_sign_in_attempt",
        entityId: attempt.id,
        details: { provider: attempt.provider },
      });
    },

    async status(input: {
      companyId: string;
      userId: string;
      sessionId: string;
      audit: GatewayAuditContext;
    }): Promise<AiGatewaySignInState> {
      const attempt = await loadAttempt(input.companyId, input.userId, input.sessionId);
      if (attempt.status === "verified") {
        return presentState("verified", {
          email: attempt.email,
          emailMatches: true,
          inferenceOk: true,
        });
      }
      if (attempt.status === "failed" || attempt.status === "cancelled") {
        return presentState("failed", {
          email: attempt.email,
          emailMatches: attempt.emailMatches,
          inferenceOk: attempt.inferenceOk,
          errorCode: attempt.errorCode ?? (attempt.status === "cancelled" ? "cancelled" : "failed"),
        });
      }
      if (attempt.expiresAt.getTime() <= Date.now()) {
        return markFailed(db, input.companyId, attempt, "expired", input.audit);
      }
      const relay = await relayFor(db, input.companyId);
      if (!relay) {
        return markFailed(db, input.companyId, attempt, "gateway_relay_unavailable", input.audit);
      }
      let relayStatus;
      try {
        relayStatus = await relay.status(attempt.id);
      } catch (error) {
        return markFailed(db, input.companyId, attempt, relayErrorCode(error), input.audit);
      }
      if (relayStatus.status === "waiting" || relayStatus.status === "checking") {
        if (relayStatus.status !== attempt.status) {
          await db
            .update(aiGatewaySignInAttempts)
            .set({ status: relayStatus.status, updatedAt: new Date() })
            .where(and(
              eq(aiGatewaySignInAttempts.id, attempt.id),
              eq(aiGatewaySignInAttempts.companyId, input.companyId),
            ));
        }
        return presentState(relayStatus.status, {});
      }
      if (relayStatus.status === "failed") {
        return markFailed(db, input.companyId, attempt, "gateway_sign_in_failed", input.audit);
      }
      const email = relayStatus.email?.trim() || undefined;
      const emailMatches = Boolean(email && gatewayEmailMatchesAccount(email, attempt.account));
      if (!emailMatches) {
        return markFailed(db, input.companyId, attempt, "email_mismatch", input.audit, {
          email: email ?? null,
          emailMatches: false,
        });
      }
      let verify;
      try {
        verify = await relay.verify(attempt.id);
      } catch (error) {
        return markFailed(db, input.companyId, attempt, relayErrorCode(error), input.audit, {
          email,
          emailMatches: true,
        });
      }
      if (verify.inferenceOk !== true) {
        return markFailed(db, input.companyId, attempt, "inference_failed", input.audit, {
          email,
          emailMatches: true,
          inferenceOk: false,
        });
      }
      const now = new Date();
      await db
        .update(aiGatewaySignInAttempts)
        .set({
          status: "verified",
          email,
          emailMatches: true,
          inferenceOk: true,
          errorCode: null,
          finishedAt: now,
          updatedAt: now,
        })
        .where(and(
          eq(aiGatewaySignInAttempts.id, attempt.id),
          eq(aiGatewaySignInAttempts.companyId, input.companyId),
        ));
      await logActivity(db, {
        companyId: input.companyId,
        ...input.audit,
        action: "ai_connection.gateway_sign_in_verified",
        entityType: "ai_gateway_sign_in_attempt",
        entityId: attempt.id,
        details: { provider: attempt.provider },
      });
      return presentState("verified", { email, emailMatches: true, inferenceOk: true });
    },

    async cancel(input: {
      companyId: string;
      userId: string;
      sessionId: string;
      audit: GatewayAuditContext;
    }): Promise<{ ok: true }> {
      const attempt = await loadAttempt(input.companyId, input.userId, input.sessionId);
      if (attempt.status === "verified" || attempt.status === "failed" || attempt.status === "cancelled") {
        return { ok: true };
      }
      const now = new Date();
      await db
        .update(aiGatewaySignInAttempts)
        .set({
          status: "cancelled",
          errorCode: "cancelled",
          finishedAt: now,
          updatedAt: now,
        })
        .where(and(
          eq(aiGatewaySignInAttempts.id, attempt.id),
          eq(aiGatewaySignInAttempts.companyId, input.companyId),
        ));
      await logActivity(db, {
        companyId: input.companyId,
        ...input.audit,
        action: "ai_connection.gateway_sign_in_cancelled",
        entityType: "ai_gateway_sign_in_attempt",
        entityId: attempt.id,
        details: { provider: attempt.provider },
      });
      return { ok: true };
    },
  };
}
