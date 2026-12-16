import type { Request, RequestHandler } from "express";
import type { IncomingHttpHeaders } from "node:http";
import { isIP } from "node:net";
import { betterAuth, type Auth, type BetterAuthOptions } from "better-auth";
import { APIError, createAuthMiddleware } from "better-auth/api";
import { genericOAuth } from "better-auth/plugins";
import { drizzleAdapter } from "better-auth/adapters/drizzle";
import { toNodeHandler } from "better-auth/node";
import { z } from "zod";
import type { Db } from "@paperclipai/db";
import {
  authAccounts,
  authSessions,
  authUsers,
  authVerifications,
} from "@paperclipai/db";
import type { Config } from "../config.js";
import { isPasswordAuthDisabled } from "./password-auth-policy.js";
import {
  domainRefusal,
  emailIsInDomain,
  isGoogleDiscoveryUrl,
  oidcClientSecret,
  ALL_PROVIDER_TOKENS_NULL,
  genericRefusalLocation,
  isOwnReturnTarget,
  providerTokensCleared,
  readLocation,
  readVerifiedIdTokenClaims,
  refuseUserCreateFromProviderSignIn,
} from "./oidc-domain.js";
import { resolvePaperclipInstanceId } from "../home-paths.js";
import {
  prepareAuthMutationInvalidation,
  registerBetterAuthSessionCache,
  resolveCachedBetterAuthSessionFromHeaders,
  sessionCookieNamesForPrefix,
  type BetterAuthSessionResolver,
  type BetterAuthSessionResult,
  type BetterAuthSessionUser,
} from "./session-cache.js";
import {
  workspaceLoginHandoffPlugin,
  type WorkspaceHandoffExpectedIdentity,
} from "./workspace-login-handoff-plugin.js";
import {
  normalizeWorkspaceHandoffOrigin,
  resolveWorkspaceHandoffLocalCompanyId,
  resolveWorkspaceHandoffLocalKey,
  resolveWorkspaceHandoffLocalWorkspaceId,
} from "./workspace-login-handoff.js";

export type { BetterAuthSessionResult, BetterAuthSessionUser };

type BetterAuthHandlerTarget = Extract<Parameters<typeof toNodeHandler>[0], { handler: Auth["handler"] }>;

type BetterAuthInstance = BetterAuthHandlerTarget & BetterAuthSessionResolver & Pick<Auth, "options" | "$context">;

const OIDC_START_PATHS = new Set(["/sign-in/social", "/link-social", "/sign-in/oauth2", "/oauth2/link"]);

type OidcUserInfo = { sub: string; email: string; emailVerified: boolean; name: string; image?: string };

const oidcUserInfoSchema = z.object({
  sub: z.string().min(1),
  email: z.email(),
  email_verified: z.boolean().optional(),
  name: z.string().optional(),
  picture: z.string().optional(),
});

const AUTH_COOKIE_PREFIX_FALLBACK = "default";
const AUTH_COOKIE_PREFIX_INVALID_SEGMENTS_RE = /[^a-zA-Z0-9_-]+/g;
export const PAPERCLIP_VERIFIED_CLIENT_IP_HEADER = "x-paperclip-verified-client-ip";

function defaultSessionCookieNames(): string[] {
  return [
    ...sessionCookieNamesForPrefix(deriveAuthCookiePrefix()),
    ...sessionCookieNamesForPrefix(null),
  ];
}

export function normalizeClientIpForBetterAuth(rawIp: string | undefined | null): string | null {
  if (typeof rawIp !== "string") return null;
  let candidate = rawIp.trim();
  if (!candidate) return null;
  const zoneIdx = candidate.indexOf("%");
  if (zoneIdx > 0) {
    candidate = candidate.slice(0, zoneIdx);
  }
  const v4Mapped = candidate.match(/^::ffff:(\d{1,3}(?:\.\d{1,3}){3})$/i);
  if (v4Mapped?.[1]) {
    candidate = v4Mapped[1];
  }
  return isIP(candidate) !== 0 ? candidate : null;
}

export function resolveVerifiedClientIpFromRequest(
  req: Pick<Request, "ip" | "socket">,
): string | null {
  return (
    normalizeClientIpForBetterAuth(req.ip)
    ?? normalizeClientIpForBetterAuth(req.socket?.remoteAddress)
  );
}

export function legacyAccountIssuerForCreate(account: { providerId: string; issuer?: unknown }): string | null {
  if (typeof account.issuer === "string" && account.issuer.trim()) return account.issuer;
  return account.providerId === "credential" ? "local:credential" : null;
}

export function deriveAuthCookiePrefix(instanceId = resolvePaperclipInstanceId()): string {
  const scopedInstanceId = instanceId
    .trim()
    .replace(AUTH_COOKIE_PREFIX_INVALID_SEGMENTS_RE, "-")
    .replace(/^-+|-+$/g, "") || AUTH_COOKIE_PREFIX_FALLBACK;
  return `paperclip-${scopedInstanceId}`;
}

export function buildBetterAuthAdvancedOptions(input: { disableSecureCookies: boolean }) {
  return {
    cookiePrefix: deriveAuthCookiePrefix(),
    ...(input.disableSecureCookies ? { useSecureCookies: false } : {}),
    ipAddress: {
      ipAddressHeaders: [PAPERCLIP_VERIFIED_CLIENT_IP_HEADER],
    },
  };
}

export function shouldEnableAuthRateLimit(input: {
  deploymentMode: Config["deploymentMode"];
  deploymentExposure?: Config["deploymentExposure"];
  override?: string | undefined;
}): boolean {
  const override = input.override?.trim().toLowerCase();
  if (override === "true") return true;
  if (override === "false") return false;

  return input.deploymentMode === "authenticated";
}

export function buildBetterAuthRateLimitOptions(input: {
  deploymentMode: Config["deploymentMode"];
  deploymentExposure?: Config["deploymentExposure"];
  override?: string | undefined;
}) {
  return {
    enabled: shouldEnableAuthRateLimit(input),
  };
}

export function shouldDisableSecureAuthCookies(input: {
  deploymentMode: Config["deploymentMode"];
  deploymentExposure?: Config["deploymentExposure"];
  authBaseUrlMode: Config["authBaseUrlMode"];
  authPublicBaseUrl: string | undefined;
  publicUrl?: string | undefined;
  managedRuntimePublicUrl?: string | undefined;
  requestUrl?: string | undefined;
}): boolean {
  const publicUrl = (
    input.publicUrl?.trim() ||
    (input.authBaseUrlMode === "explicit" ? input.authPublicBaseUrl?.trim() : "")
  );
  if (
    input.deploymentMode === "authenticated" &&
    isHttpsUrl(publicUrl) &&
    isHttpsUrl(input.managedRuntimePublicUrl) &&
    isHttpLoopbackUrl(input.requestUrl)
  ) {
    return true;
  }
  if (publicUrl) return publicUrl.startsWith("http://");

  return (
    input.deploymentMode === "authenticated" &&
    (
      (input.deploymentExposure === "private" && input.authBaseUrlMode === "auto") ||
      input.deploymentExposure === undefined
    )
  );
}

function isHttpsUrl(value: string | undefined): boolean {
  if (!value) return false;
  try {
    return new URL(value).protocol === "https:";
  } catch {
    return false;
  }
}

function isLoopbackHostname(hostname: string): boolean {
  const normalized = hostname.trim().toLowerCase();
  return (
    normalized === "localhost" ||
    normalized === "127.0.0.1" ||
    normalized === "[::1]" ||
    normalized === "::1"
  );
}

function isHttpLoopbackUrl(value: string | undefined): boolean {
  if (!value) return false;
  try {
    const url = new URL(value);
    return url.protocol === "http:" && isLoopbackHostname(url.hostname);
  } catch {
    return false;
  }
}

function requestUrlFromHeaders(headers: Headers): string | undefined {
  const host = headers.get("host")?.trim();
  if (!host) return undefined;

  const forwardedProtocol = headers.get("x-forwarded-proto")?.split(",", 1)[0]?.trim().toLowerCase();
  const protocol = forwardedProtocol === "http" || forwardedProtocol === "https"
    ? forwardedProtocol
    : (() => {
      try {
        return isLoopbackHostname(new URL(`http://${host}`).hostname) ? "http" : "https";
      } catch {
        return "https";
      }
    })();
  return `${protocol}://${host}`;
}

function headersFromNodeHeaders(rawHeaders: IncomingHttpHeaders): Headers {
  const headers = new Headers();
  for (const [key, raw] of Object.entries(rawHeaders)) {
    if (!raw) continue;
    if (Array.isArray(raw)) {
      for (const value of raw) headers.append(key, value);
      continue;
    }
    headers.set(key, raw);
  }
  return headers;
}

function headersFromExpressRequest(req: Request): Headers {
  const headers = headersFromNodeHeaders(req.headers);
  headers.delete(PAPERCLIP_VERIFIED_CLIENT_IP_HEADER);
  const verifiedIp = resolveVerifiedClientIpFromRequest(req);
  if (verifiedIp) {
    headers.set(PAPERCLIP_VERIFIED_CLIENT_IP_HEADER, verifiedIp);
  }
  return headers;
}

export function deriveAuthTrustedOrigins(config: Config, opts?: { listenPort?: number }): string[] {
  const baseUrl = config.authBaseUrlMode === "explicit" ? config.authPublicBaseUrl : undefined;
  const trustedOrigins = new Set<string>();

  if (baseUrl) {
    try {
      trustedOrigins.add(new URL(baseUrl).origin);
    } catch {
      // Better Auth will surface invalid base URL separately.
    }
  }
  if (config.deploymentMode === "authenticated") {
    const port = opts?.listenPort ?? config.port;
    const needsPortVariants = port !== 80 && port !== 443;
    for (const hostname of config.allowedHostnames) {
      const trimmed = hostname.trim().toLowerCase();
      if (!trimmed) continue;
      trustedOrigins.add(`https://${trimmed}`);
      trustedOrigins.add(`http://${trimmed}`);
      if (needsPortVariants) {
        trustedOrigins.add(`https://${trimmed}:${port}`);
        trustedOrigins.add(`http://${trimmed}:${port}`);
      }
    }
  }

  return Array.from(trustedOrigins);
}

/**
 * Identity a managed workspace instance compares an inbound handoff ticket
 * against. Every field comes from persisted configuration or injected runtime
 * identity — never from request headers — so a spoofed `X-Forwarded-Host` or
 * Tailscale identity header cannot retarget a ticket. Returns null when this
 * process was not started as a managed workspace, which leaves the exchange
 * endpoint unregistered.
 */
export function resolveWorkspaceHandoffIdentity(
  config: Config,
  env: NodeJS.ProcessEnv = process.env,
): WorkspaceHandoffExpectedIdentity | null {
  const key = resolveWorkspaceHandoffLocalKey(env);
  if (!key) return null;
  const configuredOrigin =
    normalizeWorkspaceHandoffOrigin(env.PAPERCLIP_PUBLIC_URL)
    ?? (config.authBaseUrlMode === "explicit"
      ? normalizeWorkspaceHandoffOrigin(config.authPublicBaseUrl)
      : null);
  return {
    key,
    instanceId: resolvePaperclipInstanceId(),
    executionWorkspaceId: resolveWorkspaceHandoffLocalWorkspaceId(env),
    companyId: resolveWorkspaceHandoffLocalCompanyId(env),
    origin: configuredOrigin,
  };
}

export function createBetterAuthInstance(db: Db, config: Config, trustedOrigins: string[]): BetterAuthInstance {
  const baseUrl = config.authBaseUrlMode === "explicit" ? config.authPublicBaseUrl : undefined;
  const publicUrl = process.env.PAPERCLIP_PUBLIC_URL?.trim() || baseUrl;
  const managedRuntimePublicUrl = process.env.PAPERCLIP_MANAGED_RUNTIME_PUBLIC_URL?.trim() || undefined;
  const secret = process.env.BETTER_AUTH_SECRET ?? process.env.PAPERCLIP_AGENT_JWT_SECRET;
  if (!secret) {
    throw new Error(
      "BETTER_AUTH_SECRET (or PAPERCLIP_AGENT_JWT_SECRET) must be set. " +
      "For local development, set BETTER_AUTH_SECRET=paperclip-dev-secret in your .env file.",
    );
  }
  const oidc = config.authOidc;
  // The application's own origin: where the sign-in may return to besides a path on it.
  const ownOrigin = (() => {
    try { return publicUrl ? new URL(publicUrl).origin : null; } catch { return null; }
  })();
  const oidcSecret = oidc ? oidcClientSecret(oidc) : undefined;
  if (oidc && !oidcSecret) {
    throw new Error("OIDC login requires a client secret in PAPERCLIP_AUTH_OIDC_CLIENT_SECRET");
  }
  // With an allowed domain, and with self sign-up closed, a person whose own email was never verified (no password
  // user verifies it) may be linked once the provider has verified the same email in that domain. With sign-up open
  // that would let someone register a victim's email first and keep the password after the victim signs in, so the
  // library's local-verification rule stays.
  const relaxLocalEmailVerification = Boolean(oidc?.allowedDomain) && config.authDisableSignUp === true;
  const disableSecureCookies = shouldDisableSecureAuthCookies({
    deploymentMode: config.deploymentMode,
    deploymentExposure: config.deploymentExposure,
    authBaseUrlMode: config.authBaseUrlMode,
    authPublicBaseUrl: config.authPublicBaseUrl,
    publicUrl,
  });

  const authConfig: BetterAuthOptions = {
    baseURL: baseUrl,
    secret,
    trustedOrigins,
    database: drizzleAdapter(db, {
      provider: "pg",
      schema: {
        user: authUsers,
        session: authSessions,
        account: authAccounts,
        verification: authVerifications,
      },
    }),
    account: {
      additionalFields: {
        issuer: { type: "string", required: false, input: false, returned: false },
      },
      ...(oidc ? { accountLinking: { enabled: true, requireLocalEmailVerified: !relaxLocalEmailVerification } } : {}),
      // Belt and braces next to storing no provider token: anything of the kind that is stored is encrypted
      // (better-auth oauth2/utils.mjs setTokenUtil). The ID token is not covered by it, hence the hooks below.
      ...(oidc ? { encryptOAuthTokens: true } : {}),
    },
    // The provider's own sign-in endpoints take an ID token in the request body and skip the authorization code, PKCE,
    // state and nonce (better-auth api/routes/sign-in.mjs, account.mjs, core oauth2/verify-id-token.mjs:55). The plugin
    // gives no way to switch that off for its providers (generic-oauth/index.mjs:295-299 does not pass
    // `disableIdTokenSignIn` to the provider options that verify-id-token.mjs:71 reads), so it is refused here.
    ...(oidc
      ? {
          hooks: {
            before: createAuthMiddleware(async (ctx) => {
              if ((ctx.path === "/sign-in/social" || ctx.path === "/link-social") && ctx.body && typeof ctx.body === "object" && "idToken" in ctx.body) {
                throw new APIError("BAD_REQUEST", { message: "Sign in through the provider's own page" });
              }
              // The sign-in returns to the application itself, not to every origin of the trusted list.
              if (OIDC_START_PATHS.has(ctx.path) && ctx.body && typeof ctx.body === "object") {
                const body = ctx.body as Record<string, unknown>;
                if (![body.callbackURL, body.errorCallbackURL, body.newUserCallbackURL].every((target) => isOwnReturnTarget(target, ownOrigin))) {
                  throw new APIError("BAD_REQUEST", { message: "Invalid return address" });
                }
              }
            }),
            // One generic refusal code in the address the person returns to: not which check refused them.
            after: createAuthMiddleware(async (ctx) => {
              if (!/^\/(oauth2\/)?callback\//.test(ctx.path)) return;
              // A redirect the endpoint threw reaches here as an error object with a 302 status and a Location header.
              const returned = ctx.context.returned as { statusCode?: number; headers?: unknown } | undefined;
              if (!returned || returned.statusCode !== 302) return;
              const location = readLocation(returned.headers);
              const generic = location ? genericRefusalLocation(location) : null;
              if (generic) throw ctx.redirect(generic);
            }),
          },
        }
      : {}),
    databaseHooks: {
      // An allowed domain makes this the organization's sign-in: it never creates a user, on any path.
      ...(oidc?.allowedDomain ? { user: { create: { before: refuseUserCreateFromProviderSignIn } } } : {}),
      account: {
        create: {
          before: async (account, context) => {
            if (oidc && account.providerId === oidc.providerId) {
              const user = await context?.context.internalAdapter.findUserById(account.userId);
              if (!relaxLocalEmailVerification && user?.emailVerified !== true) return false;
            }
            return {
              data: {
                ...account,
                issuer: legacyAccountIssuerForCreate(account),
                // The sign-in uses the provider's tokens once and never again: none is stored.
                ...(oidc && account.providerId === oidc.providerId ? providerTokensCleared(account) : {}),
              },
            };
          },
        },
        // A later refresh of the stored tokens keeps none either. A refresh update names no provider, so this does not depend on
        // it: the only accounts of this instance besides this provider's are password ones, which hold no provider token, and
        // every update nulls them, which also clears a value stored before.
        ...(oidc
          ? {
              update: {
                before: async (account: object) => ({ data: { ...account, ...ALL_PROVIDER_TOKENS_NULL } }),
              },
            }
          : {}),
      },
    },
    emailAndPassword: {
      enabled: !isPasswordAuthDisabled(),
      requireEmailVerification: false,
      disableSignUp: config.authDisableSignUp,
    },
    rateLimit: buildBetterAuthRateLimitOptions({
      deploymentMode: config.deploymentMode,
      deploymentExposure: config.deploymentExposure,
      override: process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED,
    }),
    advanced: buildBetterAuthAdvancedOptions({ disableSecureCookies }),
    // Registered only for a managed workspace instance: the plugin is what makes
    // `Open workspace` password-independent, and a control-plane instance that
    // was never handed a workspace key must not expose the exchange at all.
    ...(resolveWorkspaceHandoffIdentity(config)
      ? {
          plugins: [
            workspaceLoginHandoffPlugin({
              db,
              // Re-resolved per exchange so a hot restart cannot keep validating
              // against an origin the control plane has since republished.
              resolveExpectedIdentity: () =>
                resolveWorkspaceHandoffIdentity(config) ?? {
                  key: null,
                  instanceId: null,
                  executionWorkspaceId: null,
                  companyId: null,
                  origin: null,
                },
            }),
          ],
        }
      : {}),
  };

  if (oidc) {
    const userInfoUrl = oidc.userInfoUrl;
    const allowedDomain = oidc.allowedDomain;
    const requireHostedDomainClaim = isGoogleDiscoveryUrl(oidc.discoveryUrl);
    const fetchUserInfoFromEndpoint: ((tokens: { accessToken?: string }) => Promise<OidcUserInfo | null>) | undefined = userInfoUrl
      ? async ({ accessToken }) => {
          if (!accessToken) return null;
          try {
            const response = await fetch(userInfoUrl, {
              headers: { Authorization: `Bearer ${accessToken}` },
              redirect: "error",
            });
            if (!response.ok) return null;
            const parsed = oidcUserInfoSchema.safeParse(await response.json());
            if (!parsed.success) return null;
            const { sub, email, email_verified, name, picture } = parsed.data;
            return { sub, email, emailVerified: email_verified === true, name: name ?? email, image: picture };
          } catch {
            return null;
          }
        }
      : undefined;
    // With an allowed domain, the claims of the verified ID token decide. The plugin has already verified the token
    // (signature, issuer, audience, nonce) when it calls this; a token it could not verify never gets here, and
    // `requireIdTokenVerification` keeps the provider from being built without that verification.
    const getUserInfo = allowedDomain
      ? async (tokens: { idToken?: string; accessToken?: string }): Promise<OidcUserInfo | null> => {
          const claims = readVerifiedIdTokenClaims(tokens.idToken);
          if (!claims || typeof claims.sub !== "string" || typeof claims.email !== "string") return null;
          if (domainRefusal(claims, { allowedDomain, requireHostedDomainClaim, clientId: oidc.clientId })) return null;
          const fromEndpoint = fetchUserInfoFromEndpoint ? await fetchUserInfoFromEndpoint(tokens) : null;
          if (fetchUserInfoFromEndpoint && (!fromEndpoint || fromEndpoint.email.toLowerCase() !== claims.email.toLowerCase())) return null;
          if (fromEndpoint && (!fromEndpoint.emailVerified || !emailIsInDomain(fromEndpoint.email, allowedDomain))) return null;
          return fromEndpoint
            ? fromEndpoint
            : {
                sub: claims.sub,
                email: claims.email,
                emailVerified: true,
                name: typeof claims.name === "string" ? claims.name : claims.email,
                image: typeof claims.picture === "string" ? claims.picture : undefined,
              };
        }
      : fetchUserInfoFromEndpoint;
    const oidcPlugin = genericOAuth({
      config: [
        {
          providerId: oidc.providerId,
          discoveryUrl: oidc.discoveryUrl,
          accountSubject: ({ profile }) => typeof profile.sub === "string" ? profile.sub : "",
          ...(oidc.authorizationUrl ? { authorizationUrl: oidc.authorizationUrl } : {}),
          ...(oidc.tokenUrl ? { tokenUrl: oidc.tokenUrl } : {}),
          ...(getUserInfo ? { getUserInfo } : {}),
          ...(!userInfoUrl || allowedDomain ? { requireIdTokenVerification: true } : {}),
          // The hint only; the signed `hd` claim and the email are what is checked.
          ...(allowedDomain && requireHostedDomainClaim
            ? { authorizationUrlParams: { hd: allowedDomain }, prompt: "select_account" as const }
            : {}),
          clientId: oidc.clientId,
          clientSecret: oidcSecret,
          scopes: ["openid", "email", "profile"],
          pkce: true,
          disableSignUp: true,
        },
      ],
    });
    authConfig.plugins = [...(authConfig.plugins ?? []), oidcPlugin];
  }

  if (!baseUrl) {
    delete authConfig.baseURL;
  }

  const sessionCookieNames = sessionCookieNamesForPrefix(authConfig.advanced.cookiePrefix);
  const defaultAuth = betterAuth(authConfig);
  const supportsManagedLoopbackAuth = Boolean(
    !disableSecureCookies &&
    isHttpsUrl(publicUrl) &&
    isHttpsUrl(managedRuntimePublicUrl),
  );
  if (!supportsManagedLoopbackAuth) {
    registerBetterAuthSessionCache(defaultAuth, { db, sessionCookieNames });
    return defaultAuth;
  }

  // Better Auth fixes both the Secure attribute and the __Secure- name prefix
  // when an instance is created. Keep the public instance unchanged and route
  // only managed HTTP-loopback requests through a cookie-compatible instance.
  const loopbackAuth = betterAuth({
    ...authConfig,
    advanced: buildBetterAuthAdvancedOptions({ disableSecureCookies: true }),
  });
  const cookieSecurityInput = {
    deploymentMode: config.deploymentMode,
    deploymentExposure: config.deploymentExposure,
    authBaseUrlMode: config.authBaseUrlMode,
    authPublicBaseUrl: config.authPublicBaseUrl,
    publicUrl,
    managedRuntimePublicUrl,
  };

  const compositeAuth: BetterAuthInstance = {
    options: defaultAuth.options,
    $context: defaultAuth.$context,
    handler: (request) => {
      const auth = shouldDisableSecureAuthCookies({
        ...cookieSecurityInput,
        requestUrl: request.url,
      }) ? loopbackAuth : defaultAuth;
      return auth.handler(request);
    },
    api: {
      getSession: (input) => {
        const auth = shouldDisableSecureAuthCookies({
          ...cookieSecurityInput,
          requestUrl: requestUrlFromHeaders(input.headers),
        }) ? loopbackAuth : defaultAuth;
        return auth.api.getSession(input);
      },
    },
  };
  registerBetterAuthSessionCache(compositeAuth, { db, sessionCookieNames });
  return compositeAuth;
}

export function createBetterAuthHandler(auth: BetterAuthHandlerTarget): RequestHandler {
  const handler = toNodeHandler(auth);
  return (req, res, next) => {
    for (const key of Object.keys(req.headers)) {
      if (key.toLowerCase() === PAPERCLIP_VERIFIED_CLIENT_IP_HEADER) {
        delete req.headers[key];
      }
    }
    const verifiedIp = resolveVerifiedClientIpFromRequest(req);
    if (verifiedIp) {
      req.headers[PAPERCLIP_VERIFIED_CLIENT_IP_HEADER] = verifiedIp;
    }
    const invalidation = prepareAuthMutationInvalidation(auth, req, defaultSessionCookieNames());
    invalidation?.onBefore();
    let finalized = false;
    const finalizeAfter = (statusCode: number, succeeded: boolean) => {
      if (finalized) return;
      finalized = true;
      invalidation?.onAfter(statusCode, succeeded);
    };
    const origEnd = res.end.bind(res);
    res.end = ((...args: Parameters<typeof res.end>) => {
      finalizeAfter(res.statusCode, true);
      return origEnd(...args);
    }) as typeof res.end;
    let handlerPromise: Promise<unknown>;
    try {
      handlerPromise = Promise.resolve(handler(req, res));
    } catch (error) {
      res.end = origEnd;
      finalizeAfter(res.statusCode, false);
      next(error);
      return;
    }
    void handlerPromise.then(
      () => {
        finalizeAfter(res.statusCode, true);
      },
      (error) => {
        res.end = origEnd;
        finalizeAfter(res.statusCode, false);
        next(error);
      },
    );
  };
}

export async function resolveBetterAuthSessionFromHeaders(
  auth: BetterAuthSessionResolver,
  headers: Headers,
): Promise<BetterAuthSessionResult | null> {
  return resolveCachedBetterAuthSessionFromHeaders(auth, headers, {
    isLoopback: isHttpLoopbackUrl(requestUrlFromHeaders(headers)),
    fallbackCookieNames: defaultSessionCookieNames(),
  });
}

export async function resolveBetterAuthSession(
  auth: BetterAuthSessionResolver,
  req: Request,
): Promise<BetterAuthSessionResult | null> {
  return resolveBetterAuthSessionFromHeaders(auth, headersFromExpressRequest(req));
}
