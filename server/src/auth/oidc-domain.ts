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
  const allowedDomain = env.PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN?.trim().replace(/^@/, "");
  if (!clientId || !clientSecret || !allowedDomain) return null;
  const parsed = authOidcConfigSchema.safeParse({
    providerId: "google",
    displayName: "Google",
    discoveryUrl: GOOGLE_DISCOVERY_URL,
    clientId,
    allowedDomain,
  });
  return parsed.success ? parsed.data : null;
}

/** The client secret of the active provider: its own setting, or Google's when the provider came from the Google settings. */
export function oidcClientSecret(oidc: AuthOidcConfig, env: NodeJS.ProcessEnv = process.env): string | undefined {
  const own = env.PAPERCLIP_AUTH_OIDC_CLIENT_SECRET;
  if (own) return own;
  const google = googleOidcFromEnv(env);
  if (google && oidc.providerId === google.providerId && oidc.clientId === google.clientId) {
    return env.PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET?.trim() || undefined;
  }
  return undefined;
}

export function emailIsInDomain(email: unknown, domain: string): boolean {
  if (typeof email !== "string") return false;
  const at = email.lastIndexOf("@");
  if (at <= 0 || email.indexOf("@") !== at) return false;
  return email.slice(at + 1).toLowerCase() === domain;
}

export type IdTokenClaims = { sub?: unknown; email?: unknown; email_verified?: unknown; hd?: unknown; name?: unknown; picture?: unknown };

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
  rules: { allowedDomain: string; requireHostedDomainClaim: boolean },
): string | null {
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
