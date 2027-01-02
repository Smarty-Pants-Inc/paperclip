import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { APIError, createAuthMiddleware, getOAuthState } from "better-auth/api";
import { genericOAuth } from "better-auth/plugins";
import { z } from "zod";
import { authAccounts, authUsers, type Db } from "@paperclipai/db";
import type { AuthOidcConfig } from "@paperclipai/shared";
import {
  domainRefusal,
  GOOGLE_DISCOVERY_URL,
  isGoogleDiscoveryUrl,
  isOwnReturnTarget,
  oidcClientSecret,
  readLocation,
  readVerifiedIdTokenClaims,
} from "./oidc-domain.js";

const proofSchema = z.object({
  sub: z.string().min(1),
  email: z.email(),
  userId: z.string(),
  providerId: z.string(),
  discoveryUrl: z.string(),
  clientId: z.string(),
});
const lifetime = 300;
const confirmationHeader = "x-paperclip-link-oidc";

export function createOidcSignIn(db: Db, oidc: AuthOidcConfig, publicUrl?: string) {
  const { providerId, discoveryUrl, clientId, allowedDomain } = oidc;
  const clientSecret = oidcClientSecret(oidc);
  if (!clientSecret) throw new Error("OIDC login requires a client secret in PAPERCLIP_AUTH_OIDC_CLIENT_SECRET");
  if (providerId === "credential" || (providerId === "google" && discoveryUrl !== GOOGLE_DISCOVERY_URL)) {
    throw new Error("Use a distinct OIDC provider id. The google id is reserved for Google's discovery URL.");
  }
  const google = isGoogleDiscoveryUrl(discoveryUrl);
  const ownOrigin = publicUrl ? new URL(publicUrl).origin : null;

  // Only the verified profile of this very callback can start confirmation. OAuth
  // state may contain arbitrary client data; use its object identity, not its fields.
  const verified = new WeakMap<object, { sub: string; email: string }>();
  const plugin = genericOAuth({
    config: [{
      providerId, discoveryUrl, clientId, clientSecret,
      authorizationUrl: oidc.authorizationUrl,
      tokenUrl: oidc.tokenUrl,
      scopes: ["openid", "email", "profile"],
      pkce: true,
      disableSignUp: true,
      requireIdTokenVerification: true,
      ...(google ? { authorizationUrlParams: { hd: allowedDomain }, prompt: "select_account" as const } : {}),
      accountSubject: ({ profile }) => typeof profile.sub === "string" ? profile.sub : "",
      // genericOAuth checks the signature, issuer, audience and nonce before calling this.
      async getUserInfo(tokens) {
        const claims = readVerifiedIdTokenClaims(tokens.idToken);
        if (!claims || typeof claims.sub !== "string" || !claims.sub || typeof claims.email !== "string") return null;
        if (domainRefusal(claims, { allowedDomain, requireHostedDomainClaim: google, clientId })) return null;
        const email = claims.email.toLowerCase();
        const sub = claims.sub;
        // A known subject takes precedence over email in Better Auth. Do not let a
        // renamed or reassigned address sign in to a different local account.
        const [owner] = await db.select({ email: authUsers.email }).from(authAccounts)
          .innerJoin(authUsers, eq(authUsers.id, authAccounts.userId))
          .where(and(eq(authAccounts.providerId, providerId), eq(authAccounts.accountId, sub)));
        if (owner && owner.email.toLowerCase() !== email) return null;
        const state = await getOAuthState();
        if (!state) return null;
        verified.set(state, { email, sub });
        return { sub, email, emailVerified: true, name: email };
      },
    }],
  });

  const before = createAuthMiddleware(async (ctx) => {
    if (ctx.path === "/link-social" || ctx.path === "/oauth2/link" ||
        (ctx.path === "/sign-in/social" && ctx.body?.idToken)) {
      throw new APIError("BAD_REQUEST", { message: "Start from the sign-in page." });
    }
    if (ctx.path === "/sign-in/social" || ctx.path === "/sign-in/oauth2") {
      const body = ctx.body;
      if (![body?.callbackURL, body?.errorCallbackURL, body?.newUserCallbackURL].every((url) => isOwnReturnTarget(url, ownOrigin))) {
        throw new APIError("BAD_REQUEST", { message: "Invalid return address" });
      }
    }
    // Do not turn an expired confirmation into a normal password login.
    if (ctx.path !== "/sign-in/email" || ctx.headers?.get(confirmationHeader) !== "true") return;
    const cookie = ctx.context.createAuthCookie("oidc_link");
    const id = await ctx.getSignedCookie(cookie.name, ctx.context.secret);
    const value = id && await ctx.context.internalAdapter.findVerificationValue("oidc-link:" + id);
    const proof = value && proofSchema.parse(JSON.parse(value.value));
    if (!value || !proof || value.expiresAt.getTime() <= Date.now() ||
        proof.providerId !== providerId || proof.discoveryUrl !== discoveryUrl || proof.clientId !== clientId ||
        proof.email !== ctx.body.email.toLowerCase() || !proof.email.endsWith("@" + allowedDomain)) {
      throw new APIError("BAD_REQUEST", { message: "Start again with the same account on the sign-in page." });
    }
  });

  const after = createAuthMiddleware(async (ctx) => {
    const { internalAdapter, newSession } = ctx.context;
    const cookie = ctx.context.createAuthCookie("oidc_link");
    if (ctx.path === "/sign-in/email" && newSession && ctx.headers?.get(confirmationHeader) === "true") {
      // Only this request's successful, rate-limited password sign-in counts.
      // An existing session or a normal password login never consumes a proof.
      const id = await ctx.getSignedCookie(cookie.name, ctx.context.secret);
      const value = id && await internalAdapter.consumeVerificationValue("oidc-link:" + id);
      ctx.setCookie(cookie.name, "", { ...cookie.attributes, maxAge: 0 });
      const proof = value && proofSchema.parse(JSON.parse(value.value));
      if (!proof || proof.userId !== newSession.user.id || proof.email !== newSession.user.email.toLowerCase()) {
        throw new APIError("BAD_REQUEST", { message: "Start again from the sign-in page." });
      }
      await internalAdapter.linkAccount({ providerId, accountId: proof.sub, userId: proof.userId });
      return;
    }
    if (!ctx.path.startsWith("/callback/")) return;
    const returned = ctx.context.returned as { statusCode?: number; headers?: unknown } | undefined;
    const location = returned?.statusCode === 302 && readLocation(returned.headers);
    if (!location || newSession) return;
    const error = new URL(location, "http://local.invalid").searchParams.get("error");
    if (!error) return;
    const state = await getOAuthState();
    const identity = state && verified.get(state);
    if (identity && error === "signup_disabled") throw ctx.redirect("/auth?sso=invite");
    if (identity && error === "account_not_linked") {
      const local = await internalAdapter.findUserByEmail(identity.email, { includeAccounts: true });
      if (local?.accounts.some((a) => a.providerId === "credential" && a.password)) {
        const id = randomUUID();
        await internalAdapter.createVerificationValue({
          identifier: "oidc-link:" + id,
          value: JSON.stringify({ ...identity, userId: local.user.id, providerId, discoveryUrl, clientId }),
          expiresAt: new Date(Date.now() + lifetime * 1000),
        });
        await ctx.setSignedCookie(cookie.name, id, ctx.context.secret, { ...cookie.attributes, maxAge: lifetime, httpOnly: true });
        const params = new URLSearchParams({ sso: "connect", next: state.callbackURL });
        throw ctx.redirect("/auth?" + params);
      }
    }
    throw ctx.redirect("/auth?sso=refused");
  });

  return { plugin, hooks: { before, after } };
}
