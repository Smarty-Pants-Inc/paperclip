import { google } from "better-auth/social-providers";

/**
 * Google sign-in for people who already have an account here. It is a way back into an existing user, never a way to
 * become one: it creates no user, it links only a Google email that Google itself reports as verified and that equals the
 * user's email, and it admits one Google Workspace domain only.
 *
 * It is off unless all three settings are present. The client secret comes from the secret store through the environment
 * and is only ever handed to the library.
 */

export type GoogleSignInConfig = {
  clientId: string;
  clientSecret: string;
  /** The one Workspace domain whose people may sign in, lower case, no leading "@". */
  allowedDomain: string;
};

const DOMAIN_RE = /^(?=.{3,253}$)([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/;

export function resolveGoogleSignInConfig(env: NodeJS.ProcessEnv = process.env): GoogleSignInConfig | null {
  const clientId = env.PAPERCLIP_AUTH_GOOGLE_CLIENT_ID?.trim();
  const clientSecret = env.PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET?.trim();
  const allowedDomain = env.PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN?.trim().replace(/^@/, "").toLowerCase();
  if (!clientId || !clientSecret || !allowedDomain) return null;
  // A wildcard or anything that is not one plain domain would admit more than one Workspace: stay off.
  if (!DOMAIN_RE.test(allowedDomain)) return null;
  return { clientId, clientSecret, allowedDomain };
}

export function isGoogleSignInConfigured(env: NodeJS.ProcessEnv = process.env): boolean {
  return resolveGoogleSignInConfig(env) !== null;
}

/** Endpoints through which a social sign-in can reach the creation of a user. */
const SOCIAL_SIGN_IN_PATH_RE = /^\/(callback\/|oauth2\/callback\/|sign-in\/social$|sign-in\/oauth2$)/;

/**
 * Backs up the provider's own `disableSignUp`: whatever path a Google sign-in takes, no user row is written by it.
 * Returning false from a `before` hook stops the write.
 */
export function refuseUserCreateFromSocialSignIn(_user: unknown, context?: { path?: string } | null): false | void {
  if (context?.path && SOCIAL_SIGN_IN_PATH_RE.test(context.path)) return false;
}

export function emailIsInDomain(email: string | null | undefined, domain: string): boolean {
  if (typeof email !== "string") return false;
  const at = email.lastIndexOf("@");
  if (at <= 0 || email.indexOf("@") !== at) return false;
  return email.slice(at + 1).toLowerCase() === domain;
}

export function buildGoogleSocialProvider(config: GoogleSignInConfig) {
  const options = {
    clientId: config.clientId,
    clientSecret: config.clientSecret,
    // The library sends it as the `hd` hint and, in `getUserInfo`, refuses an ID token whose own signed `hd` claim differs.
    hd: config.allowedDomain,
    // Never create a user from a Google sign-in (callback: oauth/callback.mjs and link-account.mjs `disableSignUp`).
    disableSignUp: true,
    prompt: "select_account" as const,
  };
  const base = google(options);
  return {
    ...options,
    async getUserInfo(token: Parameters<typeof base.getUserInfo>[0]) {
      // The library decodes the ID token and answers null unless its `hd` claim is the allowed domain.
      const info = await base.getUserInfo(token);
      if (!info) return null;
      const verified = (info.user.emailVerified as unknown) === true || (info.user.emailVerified as unknown) === "true";
      // `hd` is a claim about the Workspace; the email is what is matched to a user, so it must be in the domain too.
      if (!verified || !emailIsInDomain(info.user.email, config.allowedDomain)) return null;
      return info;
    },
  };
}
