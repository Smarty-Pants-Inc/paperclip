/**
 * The organization rules on top of the OpenID Connect sign-in: one allowed domain, no user ever created by it, and a
 * Google shortcut for the settings. The sign-in itself (discovery, PKCE, ID-token verification, linking) is the plugin's.
 */

import type { AuthOidcConfig } from "@paperclipai/shared";
import { authOidcConfigSchema } from "@paperclipai/shared";

export const GOOGLE_DISCOVERY_URL = "https://accounts.google.com/.well-known/openid-configuration";

export function isGoogleDiscoveryUrl(discoveryUrl: string): boolean {
  try {
    return new URL(discoveryUrl).hostname === "accounts.google.com";
  } catch {
    return false;
  }
}

/**
 * Google sign-in, from its own three settings. Off (null) unless all three are present and the domain is one plain
 * domain; a wildcard or a list would admit more than one Workspace. `PAPERCLIP_AUTH_OIDC_*` settings take precedence and
 * are read by the caller first.
 */
export function googleOidcFromEnv(env: NodeJS.ProcessEnv = process.env): AuthOidcConfig | null {
  const clientId = env.PAPERCLIP_AUTH_GOOGLE_CLIENT_ID?.trim();
  const clientSecret = env.PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET?.trim();
  const allowedDomain = env.PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN?.trim();
  if (!clientId || !clientSecret || !allowedDomain) return null;
  const parsed = authOidcConfigSchema.safeParse({
    providerId: "google",
    displayName: "Google",
    discoveryUrl: GOOGLE_DISCOVERY_URL,
    clientId,
    allowedDomain,
  });
  // All three are set, so this is meant to be on: a domain that is not one plain domain (an "@", a wildcard, a list) stops
  // the start instead of turning the sign-in off without a word.
  if (!parsed.success) {
    throw new Error("Invalid PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN: use one plain domain, for example example.com");
  }
  return parsed.data;
}

/** The client secret of the active provider: its own setting, or Google's when the provider came from the Google settings. */
export function oidcClientSecret(oidc: AuthOidcConfig, env: NodeJS.ProcessEnv = process.env): string | undefined {
  // When the provider is the one the Google settings describe, its secret is the Google one: a stray
  // PAPERCLIP_AUTH_OIDC_CLIENT_SECRET must not replace it.
  const google = googleOidcFromEnv(env);
  if (google && JSON.stringify(google) === JSON.stringify(oidc)) {
    return env.PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET?.trim() || undefined;
  }
  return env.PAPERCLIP_AUTH_OIDC_CLIENT_SECRET || undefined;
}

export function emailIsInDomain(email: unknown, domain: string): boolean {
  if (typeof email !== "string") return false;
  const at = email.lastIndexOf("@");
  if (at <= 0 || email.indexOf("@") !== at) return false;
  const emailDomain = email.slice(at + 1);
  // ASCII only, before lower-casing: a few non-ASCII letters lower-case to ASCII ones (the Kelvin sign to "k").
  if (!/^[\x21-\x7e]+$/.test(emailDomain)) return false;
  return emailDomain.toLowerCase() === domain;
}

export type IdTokenClaims = {
  sub?: unknown; email?: unknown; email_verified?: unknown; hd?: unknown; name?: unknown; picture?: unknown; aud?: unknown; azp?: unknown;
};

/**
 * The claims of an ID token the plugin has already verified (signature, issuer, audience, nonce): the plugin verifies
 * before it calls a provider's `getUserInfo`, and the provider is only built with verification on. This reads, it does
 * not verify.
 */
export function readVerifiedIdTokenClaims(idToken: string | undefined): IdTokenClaims | null {
  if (!idToken) return null;
  const part = idToken.split(".")[1];
  if (!part) return null;
  try {
    const claims = JSON.parse(Buffer.from(part, "base64url").toString("utf8")) as unknown;
    return claims && typeof claims === "object" ? (claims as IdTokenClaims) : null;
  } catch {
    return null;
  }
}

/** Why a sign-in is refused, or null when the claims are those of a verified person of the allowed domain. */
export function domainRefusal(
  claims: IdTokenClaims,
  rules: { allowedDomain: string; requireHostedDomainClaim: boolean; clientId: string },
): string | null {
  // OpenID Connect Core 3.1.3.7: the token was issued to this client. With several audiences the authorized party must
  // be named and be this client; when it is named it must be this client either way.
  const multipleAudiences = Array.isArray(claims.aud) && claims.aud.length > 1;
  if (claims.azp !== undefined ? claims.azp !== rules.clientId : multipleAudiences) return "authorized_party_mismatch";
  const verified = claims.email_verified === true || claims.email_verified === "true";
  if (!verified) return "email_not_verified";
  if (!emailIsInDomain(claims.email, rules.allowedDomain)) return "email_outside_domain";
  // Google's `hd` is the signed claim about the Workspace; the `hd` request parameter is only a hint.
  if (rules.requireHostedDomainClaim && claims.hd !== rules.allowedDomain) return "hosted_domain_mismatch";
  return null;
}

/** Endpoints through which a social or OpenID Connect sign-in can reach the creation of a user. */
const SIGN_IN_PATH_RE = /^\/(callback\/|oauth2\/callback\/|sign-in\/social$|sign-in\/oauth2$)/;

/**
 * Backs up the provider's own `disableSignUp`: whatever path an OpenID Connect sign-in takes, it writes no user row.
 * Returning false from a `before` hook stops the write.
 */
export async function refuseUserCreateFromProviderSignIn(_user: unknown, context?: { path?: string } | null): Promise<false | void> {
  if (context?.path && SIGN_IN_PATH_RE.test(context.path)) return false;
}

/** The `Location` of a redirect the library threw, whether its headers are a `Headers` or a plain record. */
export function readLocation(headers: unknown): string | null {
  if (!headers || typeof headers !== "object") return null;
  if (typeof (headers as Headers).get === "function") return (headers as Headers).get("location");
  const record = headers as Record<string, unknown>;
  const value = record.location ?? record.Location;
  return typeof value === "string" ? value : null;
}

/**
 * The address a refused person returns to, with one generic error code in place of the library's own (sign-up closed, account
 * not linked, no user info...), which would tell them what exists here. Null when the address carries no error.
 */
/**
 * Whether a return address the browser asked for is the application's own: a path on this origin, or an absolute address whose
 * origin is the configured public one. The library's own check accepts every origin of the trusted list, which can hold
 * several (aliases, a second hostname); the sign-in returns only to the application.
 */
export function isOwnReturnTarget(target: unknown, ownOrigin: string | null): boolean {
  if (target === undefined || target === null) return true;
  if (typeof target !== "string" || target.length === 0 || /[\\\u0000-\u001f]/.test(target)) return false;
  if (target.startsWith("/")) return !target.startsWith("//");
  if (!ownOrigin) return false;
  try {
    return new URL(target).origin === ownOrigin;
  } catch {
    return false;
  }
}

export function genericRefusalLocation(location: string): string | null {
  const absolute = /^[a-z][a-z0-9+.-]*:/i.test(location);
  let url: URL;
  try {
    url = new URL(location, "http://refusal.invalid");
  } catch {
    return null;
  }
  if (!url.searchParams.has("error")) return null;
  url.searchParams.set("error", "refused");
  url.searchParams.delete("error_description");
  return absolute ? url.toString() : `${url.pathname}${url.search}${url.hash}`;
}

const PROVIDER_TOKEN_FIELDS = ["accessToken", "refreshToken", "idToken", "accessTokenExpiresAt", "refreshTokenExpiresAt"] as const;

/** The fields of an account write that hold what the provider sent, set to null where they hold anything. */
export function providerTokensCleared(account: object): Record<string, null> {
  const cleared: Record<string, null> = {};
  for (const field of PROVIDER_TOKEN_FIELDS) {
    if ((account as Record<string, unknown>)[field] != null) cleared[field] = null;
  }
  return cleared;
}

/** Every field of an account row that holds what the provider sent, nulled. */
export const ALL_PROVIDER_TOKENS_NULL = {
  accessToken: null, refreshToken: null, idToken: null, accessTokenExpiresAt: null, refreshTokenExpiresAt: null,
} as const;
