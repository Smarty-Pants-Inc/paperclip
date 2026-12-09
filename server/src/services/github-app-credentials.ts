import { createHash } from "node:crypto";
import { connectionGrants, toolConnections, type Db } from "@paperclipai/db";
import { unprocessable } from "../errors.js";
import { githubAppJwt, githubBotRequest } from "./chat-github-client.js";
import { resolveConnectionGrantSecret } from "./connection-credentials.js";
import { logger } from "../middleware/logger.js";

type Connection = typeof toolConnections.$inferSelect;
type Grant = typeof connectionGrants.$inferSelect;
const cache = new Map<string, { token: string; expiresAt: number; appSlug?: string }>();
const margin = 5 * 60_000;
const profiles = {
  read: { contents: "read", pull_requests: "read", issues: "read" },
  author: { contents: "write", pull_requests: "write", issues: "read" },
  reviewer: { contents: "read", pull_requests: "write", issues: "read" },
} as const;
export function isGitHubAppConnection(connection: Pick<Connection, "config">) {
  return connection.config.sourceTemplateKey === "github" && connection.config.connectionMethodKey === "app-installation";
}

type Installation = { account?: { login?: string }; app_slug?: string; repository_selection?: "all" | "selected"; suspended_at?: string | null };
const installations = new Map<string, { value: Installation; expiresAt: number }>();

/** Reuse the installation account across selection and minting, not a saved repository snapshot. */
export async function resolveGitHubAppInstallation(db: Db, connection: Connection, grant: Grant, jwt?: string) {
  const config = connection.config.methodConfig as Record<string, unknown> | undefined;
  if (!config || !/^[1-9]\d*$/.test(String(config.installationId ?? "")))
    throw unprocessable("The GitHub App installation configuration is invalid");
  const key = JSON.stringify([connection.companyId, connection.id, config, grant.id, grant.credentialSecretRefs]);
  const cached = installations.get(key);
  if (cached && cached.expiresAt > Date.now()) return cached.value;
  if (!jwt) {
    const ref = grant.credentialSecretRefs.find(ref => ref.configPath === "credentials.privateKey");
    if (!ref) throw unprocessable("The GitHub App private key is unavailable");
    const secret = await resolveConnectionGrantSecret(db, connection, grant, ref, { actorType: "system", consumerType: "tool_connection", consumerId: connection.id });
    jwt = githubAppJwt(String(config.appId), secret.value);
  }
  const installation = await githubBotRequest<Installation>(fetch, jwt, `/app/installations/${config.installationId}`);
  if (installation.suspended_at || !installation.account?.login
    || !["all", "selected"].includes(installation.repository_selection ?? ""))
    throw unprocessable("The GitHub App installation is unavailable");
  for (const [entry, value] of installations) if (value.expiresAt <= Date.now()) installations.delete(entry);
  if (installations.size >= 128) installations.delete(installations.keys().next().value!);
  installations.set(key, { value: installation, expiresAt: Date.now() + margin });
  return installation;
}

const bots = new Map<string, { userId: string; login: string } | "pending">();
/** The App's bot account (`<slug>[bot]`), which Git commits are attributed to; its user id is fixed per slug.
 * Synchronous, so authorship never holds up a credential: a miss starts one lookup in the background and
 * returns undefined (the default author). Only a success is kept; a failure is logged and asked again next time. */
export function gitHubAppBotIdentity(connectionId: string, appSlug: string | undefined, token: string) {
  const slug = appSlug ?? "";
  if (!/^[a-z0-9][a-z0-9-]{0,99}$/i.test(slug)) return undefined;
  const key = `${connectionId}:${slug.toLowerCase()}`;
  const known = bots.get(key);
  if (known) return known === "pending" ? undefined : known;
  if (bots.size >= 128) bots.delete(bots.keys().next().value!);
  bots.set(key, "pending");
  void githubBotRequest<{ id?: number; login?: string; type?: string }>(fetch, token, `/users/${encodeURIComponent(`${slug}[bot]`)}`).then(user => {
    if (!Number.isSafeInteger(user.id) || user.id! <= 0 || user.type !== "Bot" || user.login?.toLowerCase() !== `${slug}[bot]`.toLowerCase())
      throw unprocessable("The GitHub App bot account is unavailable");
    if (bots.has(key)) bots.set(key, { userId: String(user.id), login: user.login! });
  }).catch((error: unknown) => {
    bots.delete(key);
    logger.warn({ connectionId, reason: error instanceof Error ? error.message : String(error) },
      "GitHub App bot identity unavailable; commits use the default author");
  });
  return undefined;
}

/** Callers select/authorize the grant; stock vault ownership checks also run on cache hits. */
export async function resolveGitHubAppCredential(db: Db, connection: Connection, grant: Grant, options: { forceRefresh?: boolean; allowDraft?: boolean } = {}) {
  const config = connection.config.methodConfig as Record<string, unknown> | undefined;
  // The connect-time health check runs on the still-draft connection (seam 0169 follow-up).
  if ((options.allowDraft ? connection.status !== "draft" : (!connection.enabled || connection.status !== "active")) || grant.status !== "active" || !config
    || grant.kind !== (connection.credentialPolicy === "per_user" ? "user" : connection.credentialPolicy === "per_agent" ? "agent" : "organization")
    || (config.version !== undefined && config.version !== 1 && config.version !== "1")
    || !/^(?:[1-9]\d*|Iv[0-9][A-Za-z0-9.]{1,97})$/.test(String(config.appId ?? ""))
    || !/^[1-9]\d*$/.test(String(config.installationId ?? "")) || typeof config.repositories !== "string")
    throw unprocessable("The GitHub App installation configuration is invalid or inactive");
  const repositories = [...new Set(config.repositories.split(/[,\n]/).map(repo => repo.trim().toLowerCase()).filter(Boolean))].sort();
  if (!repositories.length || repositories.length > 500 || repositories.some(repo => !/^[a-z0-9][a-z0-9-]*\/[a-z0-9_.-]+$/.test(repo)))
    throw unprocessable("The GitHub App repository selection is invalid");
  let permissions: Record<string, string>;
  try {
    permissions = config.permissionProfile === "custom" ? JSON.parse(String(config.customPermissions)) : profiles[config.permissionProfile as keyof typeof profiles];
    if (!permissions || Array.isArray(permissions) || typeof permissions !== "object" || !Object.keys(permissions).length
      || Object.entries(permissions).some(([key, level]) => !/^[a-z][a-z0-9_]*$/.test(key) || !["read", "write", "admin"].includes(level))) throw new Error();
  } catch { throw unprocessable("The GitHub App permissions are invalid"); }
  const ref = grant.credentialSecretRefs.find(ref => ref.configPath === "credentials.privateKey");
  if (!ref) throw unprocessable("The GitHub App private key is unavailable");
  const secret = await resolveConnectionGrantSecret(db, connection, grant, ref, { actorType: "system", consumerType: "tool_connection", consumerId: connection.id });
  const key = createHash("sha256").update(JSON.stringify([connection.companyId, connection.id, grant, config, ref, secret.latestVersion, secret.value])).digest("hex");
  const cached = cache.get(key);
  if (!options.forceRefresh && cached && cached.expiresAt > Date.now() + margin) return cached;
  cache.delete(key);
  let jwt: string;
  try { jwt = githubAppJwt(String(config.appId), secret.value); }
  catch { throw unprocessable("The GitHub App private key is invalid"); }
  const installation = await resolveGitHubAppInstallation(db, connection, grant, jwt);
  if (repositories.some(repo => repo.split("/")[0] !== installation.account!.login!.toLowerCase()))
    throw unprocessable("The GitHub App installation does not match the selected repositories");
  const minted = await githubBotRequest<{ token?: string; expires_at?: string }>(fetch, jwt, `/app/installations/${config.installationId}/access_tokens`, {
    method: "POST", body: { repositories: repositories.map(repo => repo.split("/")[1]), permissions },
  });
  const credential = { token: minted.token ?? "", expiresAt: Date.parse(minted.expires_at ?? ""), appSlug: installation.app_slug };
  if (!credential.token.trim() || !Number.isFinite(credential.expiresAt) || credential.expiresAt <= Date.now() + margin)
    throw unprocessable("GitHub returned an invalid installation access token");
  for (const [entry, value] of cache) if (value.expiresAt <= Date.now() + margin) cache.delete(entry);
  if (cache.size >= 128) cache.delete(cache.keys().next().value!);
  cache.set(key, credential);
  gitHubAppBotIdentity(connection.id, credential.appSlug, credential.token); // warm-up, not awaited
  return credential;
}
