import { createHash } from "node:crypto";
import { connectionGrants, toolConnections, type Db } from "@paperclipai/db";
import { HttpError, unprocessable } from "../errors.js";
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

/** Fork: the repositories saved on a connection, in their saved order. */
export function savedGitHubRepositories(connection: Pick<Connection, "config">) {
  const config = connection.config.methodConfig as Record<string, unknown> | undefined;
  return new Set(typeof config?.repositories === "string"
    ? config.repositories.split(/[,\n]/).map(repo => repo.trim().toLowerCase()).filter(Boolean) : []);
}

type Installation = { account?: { login?: string }; app_slug?: string; repository_selection?: "all" | "selected"; suspended_at?: string | null };
const installations = new Map<string, { value: Installation; expiresAt: number }>();

/** Reuse the installation account across selection and minting, not a saved repository snapshot. */
export async function resolveGitHubAppInstallation(db: Db, connection: Connection, grant: Grant, jwt?: string) {
  const config = connection.config.methodConfig as Record<string, unknown> | undefined;
  const key = JSON.stringify([connection.companyId, connection.id, config, grant.id, grant.credentialSecretRefs]);
  const cached = installations.get(key);
  if (cached && cached.expiresAt > Date.now()) return cached.value;
  const installation = await readInstallation(db, connection, grant, jwt);
  for (const [entry, value] of installations) if (value.expiresAt <= Date.now()) installations.delete(entry);
  if (installations.size >= 128) installations.delete(installations.keys().next().value!);
  installations.set(key, { value: installation, expiresAt: Date.now() + margin });
  return installation;
}

async function readInstallation(db: Db, connection: Connection, grant: Grant, jwt?: string, waitMs?: number) {
  const config = connection.config.methodConfig as Record<string, unknown> | undefined;
  if (!config || !/^[1-9]\d*$/.test(String(config.installationId ?? "")))
    throw unprocessable("The GitHub App installation configuration is invalid");
  if (!jwt) {
    const ref = grant.credentialSecretRefs.find(ref => ref.configPath === "credentials.privateKey");
    if (!ref) throw unprocessable("The GitHub App private key is unavailable");
    const secret = await resolveConnectionGrantSecret(db, connection, grant, ref, { actorType: "system", consumerType: "tool_connection", consumerId: connection.id });
    try { jwt = githubAppJwt(String(config.appId), secret.value); }
    catch (error) {
      if (waitMs === undefined) throw error;
      throw unprocessable("The GitHub App private key is invalid");
    }
  }
  const installation = await githubBotRequest<Installation>(fetch, jwt, `/app/installations/${config.installationId}`, { waitMs });
  if (installation.suspended_at || !installation.account?.login
    || !["all", "selected"].includes(installation.repository_selection ?? ""))
    throw unprocessable("The GitHub App installation is unavailable");
  return installation;
}

// Fork: discovery shares a request and the last definite answer, never the call cache.
type ListingAnswer = Installation | null | undefined;
type ListingEntry = { version: string; value: ListingAnswer; checkAfter: number; hold: number; pending?: Promise<ListingAnswer> };
/** Per connection, least recently checked first. The limit is far above any server's App connections. */
const listingAnswers = new Map<string, ListingEntry>();

/** Null means unavailable. Undefined means GitHub did not answer and we have no prior answer. */
export async function listedGitHubAppInstallation(db: Db, connection: Connection, grant: Grant): Promise<Installation | null | undefined> {
  const id = connection.id;
  const version = createHash("sha256").update(JSON.stringify([
    connection.companyId, connection.config.methodConfig, grant.id, grant.credentialSecretRefs,
  ])).digest("hex");
  const previous = listingAnswers.get(id);
  // Replace the entry on edits. A late response can then only update the old entry.
  const entry: ListingEntry = previous?.version === version ? previous : { version, value: undefined, checkAfter: 0, hold: 0 };
  if (entry.checkAfter > Date.now()) return entry.value;
  if (!entry.pending) {
    listingAnswers.delete(id);
    listingAnswers.set(id, entry);
    if (listingAnswers.size > 4096) listingAnswers.delete(listingAnswers.keys().next().value!);
    entry.pending = refreshListingAnswer(db, connection, grant, entry).finally(() => { delete entry.pending; });
  }
  return entry.pending;
}

async function refreshListingAnswer(db: Db, connection: Connection, grant: Grant, entry: ListingEntry) {
  const started = performance.now();
  let firstHold = 30_000, answered = true;
  try {
    const answer = await readInstallation(db, connection, grant, undefined, 3_000);
    const owner = answer.account!.login!.toLowerCase();
    // As in credential acquisition, the installation must match every saved repository.
    entry.value = [...savedGitHubRepositories(connection)].some(repo => repo.split("/")[0] !== owner)
      ? null : { account: { login: owner }, repository_selection: answer.repository_selection };
  } catch (error) {
    if (!(error instanceof HttpError) || error.status >= 500 || (error.details as { retryable?: boolean } | undefined)?.retryable) {
      answered = false;
      // A quick error should not hide a recovered installation for the next 30 seconds.
      if (performance.now() - started < 1_000) firstHold = 5_000;
    } else entry.value = null;
  }
  // Every check reads the private key, and each read is recorded. So no answer is asked for again on the very next
  // listing: a yes stands for 5 minutes. Anything else is checked again soon, in case GitHub restores the App, and then
  // twice as late each time, up to those same 5 minutes.
  entry.hold = answered && entry.value ? 0 : Math.min(margin, Math.max(firstHold, entry.hold * 2));
  entry.checkAfter = Date.now() + (entry.hold || margin);
  return entry.value;
}

type BotIdentity = { userId: string; login: string };
type BotEntry = BotIdentity | Promise<BotIdentity | undefined> | { failedUntil: number };
/** Per connection and App slug, least recently used first. The limit is far above any company's App connections. */
const bots = new Map<string, BotEntry>();
const keepBot = (key: string, entry: BotEntry) => {
  bots.delete(key);
  bots.set(key, entry);
  if (bots.size > 4096) bots.delete(bots.keys().next().value!);
};
/** A failed lookup's fixed reason and GitHub's HTTP status, if it answered. The warning carries only these: never an
 * exception's message, which (a JSON parser's, say) can quote GitHub's response text. */
class BotLookupFailure {
  constructor(readonly reason: string, readonly status?: number) {}
}
const noBotIdentity = (connectionId: string, failure: BotLookupFailure, waitMs?: number) => logger.warn(
  { connectionId, reason: failure.reason, ...(failure.status === undefined ? {} : { status: failure.status }), ...(waitMs === undefined ? {} : { waitMs }) },
  "GitHub App bot identity unavailable; commits use the default author");
/** The App's bot account (`<slug>[bot]`), which Git commits are attributed to; its user id is fixed per slug.
 * A miss starts one lookup that later callers share. A success is kept. A definite wrong answer (not a Bot, another
 * login, a bad id, no such account) is kept 5 minutes; a transient failure (429, 5xx, timeout, network) is not, so the
 * next operation asks again. Each failure is logged once. The caller waits at most `waitMs` (none without it), then
 * gets undefined: the default author, never a lost credential. */
export async function gitHubAppBotIdentity(connectionId: string, appSlug: string | undefined, token: string, waitMs?: number) {
  const slug = appSlug ?? "";
  if (!/^[a-z0-9][a-z0-9-]{0,99}$/i.test(slug)) return undefined;
  const key = `${connectionId}:${slug.toLowerCase()}`;
  let known = bots.get(key);
  if (known && "failedUntil" in known && known.failedUntil <= Date.now()) known = undefined;
  if (known) keepBot(key, known);
  else {
    // One request, no retry: a 429 or 5xx answers at once instead of holding every waiter for its Retry-After.
    let status: number | undefined;
    const lookup: Promise<BotIdentity | undefined> = fetch(`https://api.github.com/users/${encodeURIComponent(`${slug}[bot]`)}`, {
      redirect: "error", signal: AbortSignal.timeout(10_000),
      headers: { accept: "application/vnd.github+json", "x-github-api-version": "2022-11-28", authorization: `Bearer ${token}` },
    }).then(async response => {
      status = response.status;
      if (!response.ok) await response.body?.cancel();
      if (!response.ok && response.status !== 404) throw new BotLookupFailure("GitHub rejected the bot lookup", status);
      const user = (response.ok ? await response.json() : {}) as { id?: number; login?: string; type?: string };
      if (!Number.isSafeInteger(user.id) || user.id! <= 0 || user.type !== "Bot" || user.login?.toLowerCase() !== `${slug}[bot]`.toLowerCase()) {
        if (bots.get(key) === lookup) keepBot(key, { failedUntil: Date.now() + 5 * 60_000 });
        throw new BotLookupFailure(response.ok ? "The GitHub App bot account is unavailable" : "The GitHub App bot account does not exist", status);
      }
      const identity = { userId: String(user.id), login: user.login! };
      if (bots.get(key) === lookup) keepBot(key, identity);
      return identity;
    }).catch((error: unknown) => {
      if (bots.get(key) === lookup) bots.delete(key);
      noBotIdentity(connectionId, error instanceof BotLookupFailure ? error : new BotLookupFailure(
        error instanceof Error && error.name === "TimeoutError" ? "The GitHub App bot lookup timed out"
          : status === undefined ? "The GitHub App bot lookup failed" : "GitHub's answer to the bot lookup was unreadable", status));
      return undefined;
    });
    keepBot(key, known = lookup);
  }
  if ("failedUntil" in known) return undefined;
  if (!(known instanceof Promise)) return known;
  if (waitMs === undefined) return undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const identity = await Promise.race([known, new Promise<"late">(resolve => { timer = setTimeout(() => resolve("late"), Math.max(0, waitMs)); })])
    .finally(() => clearTimeout(timer));
  if (identity !== "late") return identity;
  noBotIdentity(connectionId, new BotLookupFailure("The GitHub App bot lookup did not answer in time"), Math.max(0, Math.round(waitMs)));
  return undefined;
}

/** Callers select/authorize the grant; stock vault ownership checks also run on cache hits. */
export async function resolveGitHubAppCredential(
  db: Db,
  connection: Connection,
  grant: Grant,
  options: { forceRefresh?: boolean; allowDraft?: boolean; issueReadRepository?: string } = {},
) {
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
  let tokenRepositories = repositories;
  let issueReadRepository: string | undefined;
  if (options.issueReadRepository !== undefined) {
    if (typeof options.issueReadRepository !== "string")
      throw unprocessable("The GitHub App issue-read repository is invalid");
    issueReadRepository = options.issueReadRepository.trim().toLowerCase();
    // The saved selection is the cap even when the installation covers all repositories.
    if (!repositories.includes(issueReadRepository))
      throw unprocessable("The requested repository is not in the GitHub App repository selection");
    if (!Object.hasOwn(permissions, "issues") || (permissions.issues !== "read" && permissions.issues !== "write"))
      throw unprocessable("The GitHub App connection does not allow issue reads");
    tokenRepositories = [issueReadRepository];
    permissions = { issues: "read" };
  }
  const ref = grant.credentialSecretRefs.find(ref => ref.configPath === "credentials.privateKey");
  if (!ref) throw unprocessable("The GitHub App private key is unavailable");
  const secret = await resolveConnectionGrantSecret(db, connection, grant, ref, { actorType: "system", consumerType: "tool_connection", consumerId: connection.id });
  const key = createHash("sha256").update(JSON.stringify([
    connection.companyId, connection.id, grant, config, ref, secret.latestVersion, secret.value, issueReadRepository,
  ])).digest("hex");
  const cached = cache.get(key);
  if (!options.forceRefresh && cached && cached.expiresAt > Date.now() + margin) return cached;
  cache.delete(key);
  let jwt: string;
  try { jwt = githubAppJwt(String(config.appId), secret.value); }
  catch { throw unprocessable("The GitHub App private key is invalid"); }
  const installation = await resolveGitHubAppInstallation(db, connection, grant, jwt);
  if (repositories.some(repo => repo.split("/")[0] !== installation.account!.login!.toLowerCase()))
    throw unprocessable("The GitHub App installation does not match the selected repositories");
  const minted = await githubBotRequest<{
    token?: string;
    expires_at?: string;
    permissions?: Record<string, string>;
    repositories?: { full_name?: string }[];
  }>(fetch, jwt, `/app/installations/${config.installationId}/access_tokens`, {
    method: "POST", body: { repositories: tokenRepositories.map(repo => repo.split("/")[1]), permissions },
  });
  if (issueReadRepository !== undefined && (minted.permissions?.issues !== "read"
    || Object.entries(minted.permissions).some(([name, level]) => !["issues", "metadata"].includes(name) || level !== "read")
    || !Array.isArray(minted.repositories) || minted.repositories.length !== 1
    || minted.repositories[0]?.full_name?.toLowerCase() !== issueReadRepository)) {
    throw unprocessable("GitHub did not confirm a token scoped to this repository and issue reads");
  }
  const credential = { token: minted.token ?? "", expiresAt: Date.parse(minted.expires_at ?? ""), appSlug: installation.app_slug };
  if (!credential.token.trim() || !Number.isFinite(credential.expiresAt) || credential.expiresAt <= Date.now() + margin)
    throw unprocessable("GitHub returned an invalid installation access token");
  for (const [entry, value] of cache) if (value.expiresAt <= Date.now() + margin) cache.delete(entry);
  if (cache.size >= 128) cache.delete(cache.keys().next().value!);
  cache.set(key, credential);
  if (issueReadRepository === undefined)
    void gitHubAppBotIdentity(connection.id, credential.appSlug, credential.token); // warm-up, not awaited
  return credential;
}
