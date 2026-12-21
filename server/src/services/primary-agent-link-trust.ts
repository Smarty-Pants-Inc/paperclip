import { createHash, createPublicKey, randomUUID, verify } from "node:crypto";
import { isIP } from "node:net";
import { and, eq, inArray, isNull, lt, sql } from "drizzle-orm";
import { primaryAgentLinkSeenStatements, primaryAgentLinkSigningKeys, primaryAgentLinks, type Db } from "@paperclipai/db";
import {
  PRIMARY_AGENT_LINK_ASSERTION_HEADER,
  PRIMARY_AGENT_LINK_ASSERTION_LIFETIME_SECONDS,
  PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES,
  PRIMARY_AGENT_LINK_ACT_STATEMENTS_PER_HALF,
  PRIMARY_AGENT_LINK_ASSERTION_TYP,
  PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS,
  PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES,
  PRIMARY_AGENT_LINK_EXCHANGE_MAX_BODY_BYTES,
  PRIMARY_AGENT_LINK_EXCHANGE_PATH,
  PRIMARY_AGENT_LINK_SEEN_STATEMENTS_PER_HALF,
  PRIMARY_AGENT_LINK_SUBJECT_PREFIX,
  PRIMARY_AGENT_LINK_TRUSTED_KEYS_PER_HALF,
  primaryAgentLinkExchangeEnvelopeSchema,
  primaryAgentLinkIssuerPath,
  type PrimaryAgentLinkAssertionClaims,
  type PrimaryAgentLinkExchangeEnvelope,
  type PrimaryAgentLinkExchangeKind,
  type PrimaryAgentLinkPeerRefusal,
} from "@paperclipai/shared";
import { runtimeCanonicalOrigin } from "./cloud-runtime-identity.js";
import { guardedRemoteHttpFetch } from "./remote-http-fetch.js";
import { WORKLOAD_IDENTITY_ALGORITHM, workloadIdentityPublicOrigin, workloadIdentityService } from "./workload-identity.js";

/**
 * Trust between two servers for primary agent links. Nothing secret crosses: each call carries a statement
 * signed with the sending company's link-only key (never the key that signs connection tokens for clouds),
 * and the receiver checks it against the key set it reads from the address an instance admin recorded on its
 * own half of the link. What this proves is which company of which server sent the call, for which of that
 * company's mapped people; it does not prove which run or agent on the other server asked.
 */

export type PrimaryAgentLinkRow = typeof primaryAgentLinks.$inferSelect;

/** Set only on TEST servers in one box: allows http on loopback addresses for links. */
export const PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK_ENV = "PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK";

const KEY_SET_TTL_MS = 5 * 60 * 1000;
const KEY_SET_FORCED_REFETCH_MIN_MS = 60 * 1000;
const CONNECT_TIMEOUT_MS = 5_000;
const TOTAL_TIMEOUT_MS = 15_000;
const MAX_ANSWER_BYTES = PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES;
const MAX_KEY_SET_BYTES = 64 * 1024;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export class PrimaryAgentLinkTrustError extends Error {
  constructor(readonly code: "assertion_invalid" | "no_link" | "no_public_origin" | "needs_reissue" | "key_not_trusted", message: string) {
    super(message);
  }
}

export function primaryAgentLinksAllowInsecureLoopback(env: NodeJS.ProcessEnv = process.env) {
  return env[PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK_ENV]?.trim().toLowerCase() === "true";
}

function isLoopbackHost(hostname: string) {
  const host = hostname.replace(/^\[|\]$/g, "").toLowerCase();
  if (host === "localhost" || host.endsWith(".localhost")) return true;
  if (isIP(host) === 4) return host.startsWith("127.");
  return host === "::1";
}

function isIpLiteral(hostname: string) {
  return isIP(hostname.replace(/^\[|\]$/g, "")) !== 0;
}

/**
 * The address rule for a link's servers: an origin only (no path, query or credentials), over https, on a
 * name (not an IP literal, not localhost). On an isolated TEST box with the insecure flag, and only there,
 * http on a loopback address passes too. Returns the lower-case origin, or null.
 */
export function primaryAgentLinkOrigin(value: string | null | undefined, env: NodeJS.ProcessEnv = process.env): string | null {
  if (!value) return null;
  let url: URL;
  try {
    url = new URL(value.trim());
  } catch {
    return null;
  }
  if (url.username || url.password || url.search || url.hash) return null;
  if (url.pathname !== "/" && url.pathname !== "") return null;
  if (isLoopbackHost(url.hostname)) {
    return primaryAgentLinksAllowInsecureLoopback(env) && (url.protocol === "http:" || url.protocol === "https:")
      ? url.origin.toLowerCase() : null;
  }
  if (url.protocol !== "https:" || isIpLiteral(url.hostname)) return null;
  return url.origin.toLowerCase();
}

const configuredOrigins = new WeakMap<object, () => string | null | undefined>();

/** Each assembled app names its own public address for links (several apps may share one process in tests). */
export function configurePrimaryAgentLinkOrigin(db: Db, origin: () => string | null | undefined) {
  configuredOrigins.set(db, origin);
}

/** This server's own address for links, checked by the address rule, or null when it has none it may use. */
export function primaryAgentLinkOwnOrigin(db: Db): string | null {
  const configured = configuredOrigins.get(db);
  const raw = runtimeCanonicalOrigin() ?? configured?.() ?? workloadIdentityPublicOrigin();
  return primaryAgentLinkOrigin(raw ?? null);
}

/** A company's link issuer: its own path, apart from the connection-token issuer. */
export function primaryAgentLinkIssuer(origin: string, companyId: string) {
  return `${origin}${primaryAgentLinkIssuerPath(companyId)}`;
}

export function sha256Hex(value: Buffer | string) {
  return createHash("sha256").update(value).digest("hex");
}

function decodeJson(part: string | undefined): Record<string, unknown> | null {
  if (!part || !/^[A-Za-z0-9_-]+$/.test(part)) return null;
  try {
    const value = JSON.parse(Buffer.from(part, "base64url").toString("utf8"));
    return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
  } catch {
    return null;
  }
}

function linkKeys(db: Db) {
  return workloadIdentityService(db, { purpose: "primary_agent_link" });
}

/** The key ids a company publishes for links that sign now or will next (its active key and a planned next one). */
async function publishedLinkKeyIds(db: Db, companyId: string): Promise<string[]> {
  const rows = await db.select({ keyId: primaryAgentLinkSigningKeys.keyId }).from(primaryAgentLinkSigningKeys).where(and(
    eq(primaryAgentLinkSigningKeys.companyId, companyId), inArray(primaryAgentLinkSigningKeys.status, ["active", "next"]),
  )).limit(4);
  return rows.map((row) => row.keyId);
}

/**
 * Signs the statement for one call from this half to the other, with the company's link-only key. Refused
 * while this server's address differs from the one the half was made with. Every attempt gets a fresh
 * statement (a fresh `jti`); a retried message keeps its message id.
 */
export async function signPrimaryAgentLinkAssertion(
  db: Db,
  input: { link: PrimaryAgentLinkRow; kind: PrimaryAgentLinkExchangeKind; bodySha256: string; now?: Date },
) {
  const origin = primaryAgentLinkOwnOrigin(db);
  if (!origin) throw new PrimaryAgentLinkTrustError("no_public_origin", "This server has no public address links may use.");
  const issuer = primaryAgentLinkIssuer(origin, input.link.companyId);
  if (issuer !== input.link.localIssuer) {
    throw new PrimaryAgentLinkTrustError("needs_reissue", "This server's address changed since the link was made.");
  }
  const issuedAt = Math.floor((input.now ?? new Date()).getTime() / 1000);
  const published = await publishedLinkKeyIds(db, input.link.companyId);
  const claims: PrimaryAgentLinkAssertionClaims = {
    iss: issuer,
    sub: `${PRIMARY_AGENT_LINK_SUBJECT_PREFIX}${input.link.userId}`,
    aud: `${input.link.peerServer}${PRIMARY_AGENT_LINK_EXCHANGE_PATH}`,
    to_company: input.link.peerCompanyId,
    to_user: input.link.peerUserId,
    kind: input.kind,
    body_sha256: input.bodySha256,
    iat: issuedAt,
    nbf: issuedAt,
    exp: issuedAt + PRIMARY_AGENT_LINK_ASSERTION_LIFETIME_SECONDS,
    jti: randomUUID(),
    // The keys this company publishes now, so a receiver that trusts the signing key also learns a planned next one.
    ...(published.length > 0 ? { link_kids: published } : {}),
  };
  const signed = await linkKeys(db).signCompanyStatement({
    companyId: input.link.companyId,
    typ: PRIMARY_AGENT_LINK_ASSERTION_TYP,
    claims: claims as unknown as Record<string, unknown>,
  });
  return { assertion: signed.token, keyId: signed.keyId, issuer, claims };
}

type PublicJwk = { kid?: unknown; kty?: unknown; crv?: unknown; x?: unknown; y?: unknown };
type CachedKeySet = { keys: PublicJwk[]; fetchedAt: number; forcedAt: number };
const keySetCache = new Map<string, CachedKeySet>();

function keySetUrl(peerServer: string, peerCompanyId: string) {
  return `${peerServer}${primaryAgentLinkIssuerPath(peerCompanyId)}/jwks.json`;
}

/**
 * Drops cached key sets: one company's, one server's, or every one. An emergency stop (an admin's stop of a
 * half, the kill switch) evicts them, so a key rotated out at the other server is never trusted from cache
 * once contact resumes. Otherwise a cached set lives 5 minutes, as the publisher's cache header says.
 */
export function evictPrimaryAgentLinkKeySetCache(scope?: { peerServer: string; peerCompanyId?: string }) {
  if (!scope) {
    keySetCache.clear();
    return;
  }
  for (const url of [...keySetCache.keys()]) {
    if (scope.peerCompanyId ? url === keySetUrl(scope.peerServer, scope.peerCompanyId) : url.startsWith(`${scope.peerServer}/`)) {
      keySetCache.delete(url);
    }
  }
}

async function readAnswerText(response: Response, limit: number): Promise<string | null> {
  const reader = response.body?.getReader();
  if (!reader) return "";
  const chunks: Uint8Array[] = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > limit) {
      await reader.cancel().catch(() => undefined);
      return null;
    }
    chunks.push(value);
  }
  return Buffer.concat(chunks).toString("utf8");
}

function guardedFetchOptions() {
  return {
    allowPrivateNetwork: primaryAgentLinksAllowInsecureLoopback(),
    connectTimeoutMs: CONNECT_TIMEOUT_MS,
    responseTimeoutMs: TOTAL_TIMEOUT_MS,
    error: (message: string, code: string) => Object.assign(new Error(message), { code }),
  };
}

/** The other company's published link keys: from this database when it lives here, else over guarded HTTP. */
async function fetchKeySet(db: Db, peerServer: string, peerCompanyId: string): Promise<PublicJwk[] | null> {
  if (peerServer === primaryAgentLinkOwnOrigin(db)) {
    const set = await linkKeys(db).publicKeySet(peerCompanyId);
    return set?.keys ?? [];
  }
  try {
    const response = await guardedRemoteHttpFetch(keySetUrl(peerServer, peerCompanyId), {
      method: "GET",
      headers: { accept: "application/json" },
      signal: AbortSignal.timeout(TOTAL_TIMEOUT_MS),
    }, guardedFetchOptions());
    if (response.status === 404) return [];
    if (response.status !== 200) return null;
    const text = await readAnswerText(response, MAX_KEY_SET_BYTES);
    if (text === null) return null;
    const parsed = JSON.parse(text) as { keys?: unknown };
    return Array.isArray(parsed.keys) ? parsed.keys as PublicJwk[] : null;
  } catch {
    // A transient failure: the call is refused, and the half is not marked "needs re-issue" for it.
    return null;
  }
}

async function keyFor(db: Db, peerServer: string, peerCompanyId: string, kid: string): Promise<PublicJwk | null> {
  const url = keySetUrl(peerServer, peerCompanyId);
  const now = Date.now();
  let cached = keySetCache.get(url);
  if (!cached || now - cached.fetchedAt > KEY_SET_TTL_MS) {
    const keys = await fetchKeySet(db, peerServer, peerCompanyId);
    if (keys) {
      cached = { keys, fetchedAt: now, forcedAt: cached?.forcedAt ?? 0 };
      keySetCache.set(url, cached);
    }
  }
  let key = cached?.keys.find((candidate) => candidate.kid === kid) ?? null;
  // An unknown key id: read the set again (an emergency rotation), at most once every 60 seconds per issuer.
  if (!key && (!cached || now - cached.forcedAt >= KEY_SET_FORCED_REFETCH_MIN_MS)) {
    const keys = await fetchKeySet(db, peerServer, peerCompanyId);
    if (keys) {
      cached = { keys, fetchedAt: now, forcedAt: now };
      keySetCache.set(url, cached);
    } else if (cached) {
      cached.forcedAt = now;
    }
    key = cached?.keys.find((candidate) => candidate.kid === kid) ?? null;
  }
  return key;
}

type UnverifiedStatement = {
  parts: [string, string, string];
  kid: string;
  claims: PrimaryAgentLinkAssertionClaims;
  peerServer: string;
  peerCompanyId: string;
  peerUserId: string;
};

/** Reads a statement's form and claims without trusting them: the half they name is looked up, nothing is changed. */
function readStatement(db: Db, assertion: string): UnverifiedStatement {
  const invalid = (message: string) => new PrimaryAgentLinkTrustError("assertion_invalid", message);
  const parts = assertion.split(".");
  if (parts.length !== 3) throw invalid("The statement is not a signed token.");
  const header = decodeJson(parts[0]);
  if (!header || header.typ !== PRIMARY_AGENT_LINK_ASSERTION_TYP || header.alg !== WORKLOAD_IDENTITY_ALGORITHM
    || typeof header.kid !== "string" || header.kid.length > 200) {
    throw invalid("The statement is not a primary agent link statement.");
  }
  const claims = decodeJson(parts[1]) as Partial<PrimaryAgentLinkAssertionClaims> | null;
  if (!claims || typeof claims.iss !== "string" || typeof claims.sub !== "string" || typeof claims.aud !== "string"
    || typeof claims.to_company !== "string" || typeof claims.to_user !== "string" || typeof claims.kind !== "string"
    || typeof claims.body_sha256 !== "string" || typeof claims.iat !== "number" || typeof claims.nbf !== "number"
    || typeof claims.exp !== "number" || typeof claims.jti !== "string" || claims.jti.length === 0 || claims.jti.length > 200) {
    throw invalid("The statement is missing a claim.");
  }
  // The issuer must be the canonical link issuer of a company of a server links may use.
  const match = /^(.+)\/oidc\/companies\/([0-9a-f-]{36})\/primary-agent-links$/.exec(claims.iss);
  const peerServer = match ? primaryAgentLinkOrigin(match[1]) : null;
  if (!match || !peerServer || !UUID.test(match[2]!) || claims.iss !== primaryAgentLinkIssuer(peerServer, match[2]!)) {
    throw invalid("The statement's issuer is not a company of a server links may use.");
  }
  const own = primaryAgentLinkOwnOrigin(db);
  if (!own || claims.aud !== `${own}${PRIMARY_AGENT_LINK_EXCHANGE_PATH}`) throw invalid("The statement is for another server.");
  if (!claims.sub.startsWith(PRIMARY_AGENT_LINK_SUBJECT_PREFIX)) throw invalid("The statement does not name a person.");
  if (!UUID.test(claims.to_company)) throw new PrimaryAgentLinkTrustError("no_link", "No link matches.");
  const introduced = (claims as { link_kids?: unknown }).link_kids;
  if (introduced !== undefined && (!Array.isArray(introduced) || introduced.length > 4
    || introduced.some((kid) => typeof kid !== "string" || kid.length === 0 || kid.length > 200))) {
    throw invalid("The statement's published key ids are malformed.");
  }
  return {
    parts: parts as [string, string, string],
    kid: header.kid,
    claims: claims as PrimaryAgentLinkAssertionClaims,
    peerServer,
    peerCompanyId: match[2]!,
    peerUserId: claims.sub.slice(PRIMARY_AGENT_LINK_SUBJECT_PREFIX.length),
  };
}

async function findHalf(db: Db, statement: UnverifiedStatement) {
  const [link] = await db.select().from(primaryAgentLinks).where(and(
    eq(primaryAgentLinks.companyId, statement.claims.to_company),
    eq(primaryAgentLinks.peerServer, statement.peerServer),
    eq(primaryAgentLinks.peerCompanyId, statement.peerCompanyId),
    eq(primaryAgentLinks.peerUserId, statement.peerUserId),
  ));
  return link ?? null;
}

async function verifyStatement(db: Db, statement: UnverifiedStatement, link: PrimaryAgentLinkRow, rawBody: Buffer, now: Date): Promise<string> {
  const invalid = (message: string) => new PrimaryAgentLinkTrustError("assertion_invalid", message);
  const { claims, parts } = statement;
  if (claims.to_user !== link.userId) throw invalid("The statement is for another person.");
  const jwk = await keyFor(db, link.peerServer, link.peerCompanyId, statement.kid);
  if (!jwk || jwk.kty !== "EC" || jwk.crv !== "P-256" || typeof jwk.x !== "string" || typeof jwk.y !== "string") {
    throw invalid("No published key matches the statement.");
  }
  let verified = false;
  try {
    verified = verify("sha256", Buffer.from(`${parts[0]}.${parts[1]}`), {
      key: createPublicKey({ key: { kty: "EC", crv: "P-256", x: jwk.x, y: jwk.y }, format: "jwk" }),
      dsaEncoding: "ieee-p1363",
    }, Buffer.from(parts[2], "base64url"));
  } catch {
    verified = false;
  }
  if (!verified) throw invalid("The statement's signature does not verify.");
  const nowSeconds = Math.floor(now.getTime() / 1000);
  const lifetime = claims.exp - claims.iat;
  if (claims.nbf !== claims.iat || lifetime <= 0 || lifetime > PRIMARY_AGENT_LINK_ASSERTION_LIFETIME_SECONDS
    || nowSeconds < claims.iat - PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS || nowSeconds > claims.exp + PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS) {
    throw invalid("The statement is not current.");
  }
  if (claims.body_sha256 !== sha256Hex(rawBody)) throw invalid("The statement does not match the body.");
  return statement.kid;
}

// ---- The trust decision for acts: which of the other company's link keys this half trusts ----

function trustedKeysOf(link: PrimaryAgentLinkRow): string[] | null {
  return Array.isArray(link.trustedKeyIds) ? link.trustedKeyIds.filter((kid): kid is string => typeof kid === "string") : null;
}

/** Keeps the newest ids, never dropping the one that must stay (the key that signed). */
function boundedKeys(keys: string[], keep: string | null) {
  const unique = [...new Set(keys)];
  while (unique.length > PRIMARY_AGENT_LINK_TRUSTED_KEYS_PER_HALF) {
    const index = unique.findIndex((kid) => kid !== keep);
    unique.splice(index, 1);
  }
  return unique;
}

/**
 * Records the trust decision on a half that has none yet (after its make, remake or re-issue): the other company's
 * published link key ids read now, from the address on the half. Nothing is recorded when none can be read; the
 * first `hello`, `stop` or message the half then verifies records the key that signed it. Elapsed time adds nothing.
 */
export async function recordPrimaryAgentLinkTrustAtBind(db: Db, link: PrimaryAgentLinkRow) {
  const keys = await fetchKeySet(db, link.peerServer, link.peerCompanyId);
  const kids = (keys ?? []).map((key) => key.kid).filter((kid): kid is string => typeof kid === "string" && kid.length > 0 && kid.length <= 200);
  if (kids.length === 0) return;
  await db.update(primaryAgentLinks).set({ trustedKeyIds: boundedKeys(kids, null), trustRecordedAt: new Date(), updatedAt: new Date() })
    .where(and(eq(primaryAgentLinks.companyId, link.companyId), eq(primaryAgentLinks.id, link.id), isNull(primaryAgentLinks.trustedKeyIds)));
}

/**
 * After a statement verified: with no trust decision yet (and not for an act), the signing key and the ids the
 * statement lists are recorded; when the signing key is already trusted, ids it lists that are new are added (a
 * planned rotation's next key). A key that is not trusted introduces nothing. Writes only when something changes.
 */
async function noteVerifiedKey(db: Db, link: PrimaryAgentLinkRow, kind: PrimaryAgentLinkExchangeKind, kid: string, listed: string[]) {
  const trusted = trustedKeysOf(link);
  let next: string[] | null = null;
  if (trusted === null) {
    if (kind === "act") return;
    next = boundedKeys([kid, ...listed], kid);
  } else if (trusted.includes(kid) && listed.some((id) => !trusted.includes(id))) {
    next = boundedKeys([...trusted, ...listed], kid);
  }
  if (!next) return;
  const unchanged = trusted === null ? isNull(primaryAgentLinks.trustedKeyIds)
    : sql`${primaryAgentLinks.trustedKeyIds} = ${JSON.stringify(trusted)}::jsonb`;
  await db.update(primaryAgentLinks).set({ trustedKeyIds: next, trustRecordedAt: new Date(), updatedAt: new Date() })
    .where(and(eq(primaryAgentLinks.companyId, link.companyId), eq(primaryAgentLinks.id, link.id), unchanged));
}

/**
 * Checks a statement from the other half, in a fixed order: type and algorithm; canonical issuer; exact
 * audience (this server's exchange path); subject namespace; the half it names exists here (else `no_link`,
 * before any key set is read); it is for this half's person; its signature verifies against the link key set
 * read from the half's own recorded address (never from the token); `nbf` = `iat`, a lifetime of at most
 * 60 seconds, and now within 30 seconds of it; and it binds the exact body received.
 */
export async function verifyPrimaryAgentLinkAssertion(
  db: Db,
  input: { assertion: string; rawBody: Buffer; now?: Date },
): Promise<{ link: PrimaryAgentLinkRow; claims: PrimaryAgentLinkAssertionClaims }> {
  const statement = readStatement(db, input.assertion);
  const link = await findHalf(db, statement);
  if (!link) throw new PrimaryAgentLinkTrustError("no_link", "No link matches.");
  await verifyStatement(db, statement, link, input.rawBody, input.now ?? new Date());
  return { link, claims: statement.claims };
}

/**
 * A stop supersedes older statements, not just the last hello. Store the signed kind and generation
 * alongside a fixed-length id digest in the replay key. The replacement stop covers the entire remaining
 * lifetime of the ids it supersedes, even if a re-issue clears the half's peer generation meanwhile.
 * An `act` statement is used once as well, in its own group with its own cap, so acts never crowd out a `hello`
 * or a `stop` and take no part in a stop's priority.
 */
async function acceptStatementOnce(
  tx: Db,
  link: PrimaryAgentLinkRow,
  claims: PrimaryAgentLinkAssertionClaims,
  envelope: PrimaryAgentLinkExchangeEnvelope,
): Promise<PrimaryAgentLinkExchangeAnswer | null> {
  const [current] = await tx.select().from(primaryAgentLinks)
    .where(and(eq(primaryAgentLinks.companyId, link.companyId), eq(primaryAgentLinks.id, link.id))).for("update");
  if (!current || current.peerServer !== link.peerServer) return refusal(404, "no_link", "No link matches.");
  const seen = primaryAgentLinkSeenStatements;
  const forHalf = and(eq(seen.companyId, link.companyId), eq(seen.linkId, link.id));
  const now = new Date();
  // Current again now that the half is held. A copy that verified in time but waited here past its window would
  // find its own key already swept: every earlier sweep ran at an earlier time, so a current statement's key is kept.
  if (Math.floor(now.getTime() / 1000) > claims.exp + PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS) {
    return refusal(401, "assertion_invalid", "The signed statement was refused.");
  }
  await tx.delete(seen).where(and(forHalf, lt(seen.expiresAt, now)));
  const rows = await tx.select().from(seen).where(forHalf);
  // The half stays bound to the same remote company and person across an address change.
  const id = sha256Hex(claims.jti);
  const { kind, generation } = envelope;
  let expiresAt = new Date((claims.exp + PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS + 1) * 1000);
  if (kind === "act") {
    const acts = rows.filter((row) => row.kind === "act");
    if (acts.some((row) => /^act:\d+:([a-f0-9]{64})$/.exec(row.jti)?.[1] === id)) {
      return refusal(409, "statement_replayed", "This statement was already used.");
    }
    if (acts.length >= PRIMARY_AGENT_LINK_ACT_STATEMENTS_PER_HALF) {
      return refusal(429, "statement_limit", "Too many statements for this link; try again later.");
    }
    await tx.insert(seen).values({
      companyId: link.companyId, linkId: link.id, jti: `act:${generation}:${id}`, kind: "act", expiresAt,
    });
    return null;
  }
  // `hello` and `stop` are counted without the acts.
  const held = rows.filter((row) => row.kind !== "act");
  const superseded: string[] = [];
  for (const row of held) {
    const key = /^(hello|stop):(\d+):([a-f0-9]{64})$/.exec(row.jti);
    // A bare id from an earlier build has no generation of its own. Keep it until it expires if the
    // half no longer has a known peer generation; otherwise only a strictly later stop can supersede it.
    const priorKind = key?.[1];
    const priorGeneration = key ? Number(key[2]) : current.peerGeneration;
    if (key ? key[3] === id : row.jti === claims.jti) {
      return refusal(409, "statement_replayed", "This statement was already used.");
    }
    if (priorGeneration === null) continue;
    // Restart always advances the generation. A hello at the stopped generation cannot reopen the link.
    if (priorGeneration > generation || (priorGeneration === generation && priorKind === "stop" && kind === "hello")) {
      return refusal(409, "stale_generation", "This statement is older than one already seen.");
    }
    if (kind === "stop" && (priorGeneration < generation || priorKind === "hello")) {
      superseded.push(row.id);
      if (row.expiresAt > expiresAt) expiresAt = row.expiresAt;
    }
  }
  if (current.peerGeneration !== null && generation < current.peerGeneration) {
    return refusal(409, "stale_generation", "This statement is older than one already seen.");
  }
  if (held.length - superseded.length >= PRIMARY_AGENT_LINK_SEEN_STATEMENTS_PER_HALF) {
    return refusal(429, "statement_limit", "Too many statements for this link; try again later.");
  }
  if (superseded.length) await tx.delete(seen).where(and(forHalf, inArray(seen.id, superseded)));
  await tx.insert(seen).values({
    companyId: link.companyId, linkId: link.id, jti: `${kind}:${generation}:${id}`, expiresAt,
  });
  return null;
}

export type PrimaryAgentLinkExchangeAnswer = { status: number; json: Record<string, unknown> };

export type PrimaryAgentLinkExchangeHandler = (input: {
  db: Db;
  link: PrimaryAgentLinkRow;
  claims: PrimaryAgentLinkAssertionClaims;
  envelope: PrimaryAgentLinkExchangeEnvelope;
  rawBody: Buffer;
}) => Promise<PrimaryAgentLinkExchangeAnswer>;

const exchangeHandlers = new Map<PrimaryAgentLinkExchangeKind, PrimaryAgentLinkExchangeHandler>();

/** Each layer adds what the exchange accepts: `hello` and `stop` with the links, `message` with messaging. */
export function registerPrimaryAgentLinkExchangeKind(kind: PrimaryAgentLinkExchangeKind, handler: PrimaryAgentLinkExchangeHandler) {
  exchangeHandlers.set(kind, handler);
}

/**
 * The local contact gate (instance guard, kill switch, company setting), checked before any key set is read or
 * any statement verified: when contact is off here, the call is refused `paused` and nothing is fetched.
 */
export type PrimaryAgentLinkContactGate = (db: Db, link: PrimaryAgentLinkRow) => Promise<PrimaryAgentLinkPeerRefusal | null>;
let contactGate: PrimaryAgentLinkContactGate | null = null;
export function setPrimaryAgentLinkContactGate(gate: PrimaryAgentLinkContactGate) {
  contactGate = gate;
}

function refusal(status: number, code: string, message: string): PrimaryAgentLinkExchangeAnswer {
  return { status, json: { error: message, code } };
}

/** Which way an exchange refusal went, for the server's own count of unauthenticated refusals. */
export type PrimaryAgentLinkExchangeOutcome = { answer: PrimaryAgentLinkExchangeAnswer; authenticated: boolean };

/**
 * One call from the other half: the route and the in-process transport both answer through here, with the same
 * bounded bytes. Nothing changes link state before the statement is verified.
 */
export async function handlePrimaryAgentLinkExchange(
  db: Db,
  input: { assertion: string | null | undefined; rawBody: Buffer | null | undefined },
): Promise<PrimaryAgentLinkExchangeAnswer> {
  return (await handlePrimaryAgentLinkExchangeWithOutcome(db, input)).answer;
}

export async function handlePrimaryAgentLinkExchangeWithOutcome(
  db: Db,
  input: { assertion: string | null | undefined; rawBody: Buffer | null | undefined },
): Promise<PrimaryAgentLinkExchangeOutcome> {
  const unauthenticated = (answer: PrimaryAgentLinkExchangeAnswer) => ({ answer, authenticated: false });
  const rawBody = input.rawBody ?? null;
  if (rawBody && rawBody.byteLength > PRIMARY_AGENT_LINK_EXCHANGE_MAX_BODY_BYTES) {
    return unauthenticated(refusal(413, "body_too_large", "The request body is too large."));
  }
  const assertion = input.assertion?.trim();
  if (!assertion || assertion.length > 8192) return unauthenticated(refusal(401, "assertion_invalid", "A signed statement is required."));
  if (!rawBody) return unauthenticated(refusal(422, "envelope_invalid", "A JSON body is required."));
  let statement: UnverifiedStatement;
  let link: PrimaryAgentLinkRow | null;
  try {
    statement = readStatement(db, assertion);
    link = await findHalf(db, statement);
  } catch (error) {
    if (error instanceof PrimaryAgentLinkTrustError) {
      return unauthenticated(error.code === "no_link"
        ? refusal(404, "no_link", "No link matches.")
        : refusal(401, "assertion_invalid", "The signed statement was refused."));
    }
    throw error;
  }
  if (!link) return unauthenticated(refusal(404, "no_link", "No link matches."));
  const gate = contactGate ? await contactGate(db, link) : null;
  if (gate) return unauthenticated(refusal(409, gate, gate === "stopped" ? "This link is stopped." : "This link is paused."));
  let kid: string;
  try {
    kid = await verifyStatement(db, statement, link, rawBody, new Date());
  } catch (error) {
    if (error instanceof PrimaryAgentLinkTrustError) {
      return unauthenticated(refusal(401, "assertion_invalid", "The signed statement was refused."));
    }
    throw error;
  }
  // An act verifies only with a key in this half's trust decision; every other kind is checked against the address.
  const trusted = trustedKeysOf(link);
  if (statement.claims.kind === "act" && !(trusted?.includes(kid))) {
    return { answer: refusal(401, PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES.keyNotTrusted,
      "This link holds no trust decision for the key that signed the statement; an instance admin here re-issues the link."), authenticated: true };
  }
  await noteVerifiedKey(db, link, statement.claims.kind, kid, statement.claims.link_kids ?? []);
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawBody.toString("utf8"));
  } catch {
    return { answer: refusal(422, "envelope_invalid", "The body is not JSON."), authenticated: true };
  }
  const envelope = primaryAgentLinkExchangeEnvelopeSchema.safeParse(parsed);
  if (!envelope.success || envelope.data.kind !== statement.claims.kind) {
    return { answer: refusal(422, "envelope_invalid", "The body is not a valid exchange envelope."), authenticated: true };
  }
  const handler = exchangeHandlers.get(envelope.data.kind);
  if (!handler) return { answer: refusal(422, "envelope_invalid", "This server does not accept that kind of call."), authenticated: true };
  const verified = { link, claims: statement.claims, envelope: envelope.data, rawBody };
  if (envelope.data.kind === "hello" || envelope.data.kind === "stop") {
    // Hold the same lock through the state change. A failed handler must not retire any replay protection.
    const answer = await db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as Db;
      const rejected = await acceptStatementOnce(tx, verified.link, verified.claims, verified.envelope);
      return rejected ?? handler({ db: tx, ...verified });
    });
    return { answer, authenticated: true };
  }
  if (envelope.data.kind === "act") {
    // An act's statement is used once under the same lock; the act itself settles in its own transactions.
    const rejected = await db.transaction(async (rawTx) =>
      acceptStatementOnce(rawTx as unknown as Db, verified.link, verified.claims, verified.envelope));
    if (rejected) return { answer: rejected, authenticated: true };
  }
  return { answer: await handler({ db, ...verified }), authenticated: true };
}

/**
 * Sends one envelope from this half to the other: in this process when the other half lives here (after the
 * sender's transaction committed), else over guarded HTTP from the server process, never from a run's box.
 * Both ways carry the same bytes and the same statement. `status: 0` means no answer arrived.
 */
export async function sendPrimaryAgentLinkEnvelope(
  db: Db,
  link: PrimaryAgentLinkRow,
  envelope: PrimaryAgentLinkExchangeEnvelope,
): Promise<PrimaryAgentLinkExchangeAnswer> {
  const body = JSON.stringify(envelope);
  const rawBody = Buffer.from(body, "utf8");
  if (rawBody.byteLength > PRIMARY_AGENT_LINK_EXCHANGE_MAX_BODY_BYTES) {
    return refusal(413, "body_too_large", "The request body is too large.");
  }
  const { assertion } = await signPrimaryAgentLinkAssertion(db, { link, kind: envelope.kind, bodySha256: sha256Hex(rawBody) });
  if (link.peerServer === primaryAgentLinkOwnOrigin(db)) {
    // The same outcome, time and size rules as over HTTP: an answer later than 15 seconds is no answer (the call
    // still settles on its own), a server error is a 500, and more than 16 KiB, or anything but a JSON object, is
    // read as an empty answer.
    const pending = handlePrimaryAgentLinkExchange(db, { assertion, rawBody })
      .catch(() => ({ status: 500, json: { error: "Internal server error" } } as PrimaryAgentLinkExchangeAnswer));
    let timer: ReturnType<typeof setTimeout> | undefined;
    const late = new Promise<null>((resolve) => {
      timer = setTimeout(() => resolve(null), TOTAL_TIMEOUT_MS);
      timer.unref?.();
    });
    const answer = await Promise.race([pending, late]).finally(() => clearTimeout(timer));
    if (!answer) return { status: 0, json: { code: "unreachable" } };
    const text = JSON.stringify(answer.json ?? {});
    return boundedAnswer(answer.status, Buffer.byteLength(text, "utf8") > MAX_ANSWER_BYTES ? null : text);
  }
  try {
    const response = await guardedRemoteHttpFetch(`${link.peerServer}${PRIMARY_AGENT_LINK_EXCHANGE_PATH}`, {
      method: "POST",
      headers: { "content-type": "application/json", accept: "application/json", [PRIMARY_AGENT_LINK_ASSERTION_HEADER]: assertion },
      body: rawBody,
      signal: AbortSignal.timeout(TOTAL_TIMEOUT_MS),
    }, guardedFetchOptions());
    return boundedAnswer(response.status, await readAnswerText(response, MAX_ANSWER_BYTES));
  } catch {
    return { status: 0, json: { code: "unreachable" } };
  }
}

/**
 * What the sender reads of an answer, on the HTTP path and in process alike: a JSON object of at most 16 KiB. A
 * larger answer (`null` text), an array, an empty body or anything that is not JSON is read as an empty object, with
 * the status kept; a caller that needs a field it does not find treats the outcome as unknown.
 */
function boundedAnswer(status: number, text: string | null): PrimaryAgentLinkExchangeAnswer {
  let json: Record<string, unknown> = {};
  try {
    const parsed = text ? JSON.parse(text) : {};
    json = parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    json = {};
  }
  return { status, json };
}
