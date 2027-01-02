import { createHash, createPublicKey, randomUUID, verify } from "node:crypto";
import { isIP } from "node:net";
import { and, eq, inArray, isNotNull, isNull, lt, sql } from "drizzle-orm";
import { primaryAgentAccountLinks, primaryAgentLinkSeenStatements, primaryAgentLinkSigningKeys, primaryAgentLinks, type Db, type PrimaryAgentLinkTrustedKey } from "@paperclipai/db";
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
import { hasActAuditRoom, holdsReceivedAct, linkCompanyIds } from "./primary-agent-link-storage.js";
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
export type PrimaryAgentAccountLinkRow = typeof primaryAgentAccountLinks.$inferSelect;

/** Set only on TEST servers in one box: allows http on loopback addresses for links. */
export const PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK_ENV = "PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK";

const KEY_SET_TTL_MS = 5 * 60 * 1000;
const KEY_SET_FORCED_REFETCH_MIN_MS = 60 * 1000;
const CONNECT_TIMEOUT_MS = 5_000;
const TOTAL_TIMEOUT_MS = 15_000;
export { TOTAL_TIMEOUT_MS as PRIMARY_AGENT_LINK_EXCHANGE_TIMEOUT_MS };
const MAX_ANSWER_BYTES = PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES;
const MAX_KEY_SET_BYTES = 64 * 1024;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export class PrimaryAgentLinkTrustError extends Error {
  constructor(readonly code: "assertion_invalid" | "no_link" | "no_public_origin" | "needs_reissue" | "server_error" | "key_not_trusted", message: string) {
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

/** The servers this one may link with, as comma-separated origins. Named by whoever runs the server; unset, links stay inside it. */
export const PRIMARY_AGENT_LINK_SERVERS_ENV = "PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS";

/**
 * Whether links may name this server: this one itself, or one its operator listed. A person and an admin choose among these and
 * never add one. On an isolated TEST box with the insecure flag, loopback addresses count as listed.
 */
export function primaryAgentLinkServerApproved(db: Db, peerServer: string, env: NodeJS.ProcessEnv = process.env): boolean {
  if (peerServer === primaryAgentLinkOwnOrigin(db)) return true;
  if (primaryAgentLinksAllowInsecureLoopback(env) && isLoopbackHost(new URL(peerServer).hostname)) return true;
  return (env[PRIMARY_AGENT_LINK_SERVERS_ENV] ?? "").split(",").some((entry) => primaryAgentLinkOrigin(entry, env) === peerServer);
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

/** RFC 7638 SHA-256 thumbprint of an EC public key: what a trusted key signs for when it vouches for the next one. */
export function primaryAgentLinkKeyThumbprint(jwk: { crv?: unknown; kty?: unknown; x?: unknown; y?: unknown }): string | null {
  if (jwk.kty !== "EC" || jwk.crv !== "P-256" || typeof jwk.x !== "string" || typeof jwk.y !== "string") return null;
  return createHash("sha256").update(JSON.stringify({ crv: jwk.crv, kty: jwk.kty, x: jwk.x, y: jwk.y })).digest("base64url");
}

/**
 * The keys a call names beside the one that signs it, so that the other half trusts a planned next key for acts. Only on
 * a half that both sides hold as confirmed now, and read again here: a stop, a restart, a re-issue or a switch may have
 * come since the caller read it. A first contact, a `stop`, a person's `account_link` and every call from an unconfirmed
 * half carry nothing beyond the approved fields; nor does a half the person made, which carries no acts.
 */
async function namedLinkKeys(db: Db, link: { companyId: string; id?: string }, kind: PrimaryAgentLinkExchangeKind) {
  if (!link.id || kind === "stop" || kind === "account_link") return [];
  const [half] = await db.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(
    eq(primaryAgentLinks.companyId, link.companyId), eq(primaryAgentLinks.id, link.id), eq(primaryAgentLinks.madeByKind, "admin"),
    isNull(primaryAgentLinks.endedAt), isNull(primaryAgentLinks.personStoppedAt), isNull(primaryAgentLinks.adminStoppedAt),
    isNotNull(primaryAgentLinks.peerGeneration), eq(primaryAgentLinks.confirmedGeneration, primaryAgentLinks.stopGeneration),
  ));
  return half ? publishedLinkKeys(db, link.companyId) : [];
}

/** The keys a company publishes for links that sign now or will next (its active key and a planned next one). */
async function publishedLinkKeys(db: Db, companyId: string): Promise<Array<{ kid: string; thumbprint: string }>> {
  const rows = await db.select({ keyId: primaryAgentLinkSigningKeys.keyId, publicJwk: primaryAgentLinkSigningKeys.publicJwk })
    .from(primaryAgentLinkSigningKeys).where(and(
      eq(primaryAgentLinkSigningKeys.companyId, companyId), inArray(primaryAgentLinkSigningKeys.status, ["active", "next"]),
    )).limit(4);
  return rows.flatMap((row) => {
    const thumbprint = primaryAgentLinkKeyThumbprint(row.publicJwk as PublicJwk);
    return thumbprint ? [{ kid: row.keyId, thumbprint }] : [];
  });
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
  const named = await namedLinkKeys(db, input.link, input.kind);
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
    // By thumbprint: the signing key vouches for a planned next one.
    ...(named.length > 0 ? { link_keys: named } : {}),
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
/** When a key set could not be read last. Until this has passed no call reads it again: unsigned calls can name a real half. */
const keySetUnread = new Map<string, number>();
const KEY_SET_UNREAD_PAUSE_MS = 10 * 1000;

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
    keySetUnread.clear();
    return;
  }
  for (const url of [...keySetCache.keys()]) {
    if (scope.peerCompanyId ? url === keySetUrl(scope.peerServer, scope.peerCompanyId) : url.startsWith(`${scope.peerServer}/`)) {
      keySetCache.delete(url);
      keySetUnread.delete(url);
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
    // A passing fault: the call is refused, and the half is not marked "needs re-issue" for it.
    return null;
  }
}

async function keyFor(db: Db, peerServer: string, peerCompanyId: string, kid: string): Promise<PublicJwk | null> {
  const url = keySetUrl(peerServer, peerCompanyId);
  const now = Date.now();
  // The set could not be read: the call is refused as a passing fault, which the sender tries again later. It never
  // counts as a refused statement, two of which would mark the sender's half "needs re-issue".
  const unread = () => new PrimaryAgentLinkTrustError("server_error", "The other server's keys cannot be read now.");
  const read = async () => {
    if (now - (keySetUnread.get(url) ?? 0) < KEY_SET_UNREAD_PAUSE_MS) throw unread();
    const keys = await fetchKeySet(db, peerServer, peerCompanyId);
    if (keys) keySetUnread.delete(url);
    else keySetUnread.set(url, now);
    if (!keys) throw unread();
    return keys;
  };
  let cached = keySetCache.get(url);
  if (!cached || now - cached.fetchedAt > KEY_SET_TTL_MS) {
    // A set past its five minutes is not trusted until it is read again: a key withdrawn over there stays withdrawn.
    cached = { keys: await read(), fetchedAt: now, forcedAt: cached?.forcedAt ?? 0 };
    keySetCache.set(url, cached);
  }
  const key = cached.keys.find((candidate) => candidate.kid === kid) ?? null;
  // An unknown key id: read the set again (an emergency rotation), at most once every 60 seconds per issuer.
  if (key || now - cached.forcedAt < KEY_SET_FORCED_REFETCH_MIN_MS) return key;
  cached.forcedAt = now;
  const keys = await read();
  keySetCache.set(url, { keys, fetchedAt: now, forcedAt: now });
  return keys.find((candidate) => candidate.kid === kid) ?? null;
}

type UnverifiedStatement = {
  parts: [string, string, string];
  kid: string;
  claims: PrimaryAgentLinkAssertionClaims;
  peerServer: string;
  peerCompanyId: string;
  peerUserId: string;
};

/**
 * Reads a statement's form and claims without trusting them: the half they name is looked up, nothing is changed.
 * Each caller reads the list of link servers after its lookup and before any key is fetched.
 */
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
  const introduced = (claims as { link_keys?: unknown }).link_keys;
  if (introduced !== undefined && (!Array.isArray(introduced) || introduced.length > 4 || introduced.some((key) => !key
    || typeof key.kid !== "string" || key.kid.length === 0 || key.kid.length > 200
    || typeof key.thumbprint !== "string" || !/^[A-Za-z0-9_-]{43}$/.test(key.thumbprint)))) {
    throw invalid("The statement's published keys are malformed.");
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
  const listed = primaryAgentLinkServerApproved(db, statement.peerServer);
  const [link] = await db.select().from(primaryAgentLinks).where(and(
    eq(primaryAgentLinks.companyId, statement.claims.to_company),
    eq(primaryAgentLinks.peerServer, statement.peerServer),
    eq(primaryAgentLinks.peerCompanyId, statement.peerCompanyId),
    eq(primaryAgentLinks.peerUserId, statement.peerUserId),
  ));
  return listed && link ? link : null;
}

/** Verifies signature, lifetime and body binding against the key set at the locally recorded peer address. */
async function verifyStatementWithAnchor(
  db: Db,
  statement: UnverifiedStatement,
  anchor: { peerServer: string; peerCompanyId: string },
  rawBody: Buffer,
  now: Date,
) {
  const invalid = (message: string) => new PrimaryAgentLinkTrustError("assertion_invalid", message);
  const { claims, parts } = statement;
  const jwk = await keyFor(db, anchor.peerServer, anchor.peerCompanyId, statement.kid);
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
  return { kid: statement.kid, thumbprint: primaryAgentLinkKeyThumbprint(jwk)! };
}

type VerifiedKey = { kid: string; thumbprint: string };

// ---- The trust decision for acts: which of the other company's link keys this half trusts ----

function trustedKeysOf(link: PrimaryAgentLinkRow): PrimaryAgentLinkTrustedKey[] | null {
  return Array.isArray(link.trustedKeys)
    ? link.trustedKeys.filter((key) => key && typeof key.kid === "string" && typeof key.thumbprint === "string")
    : null;
}

/** True when this half trusts exactly this key for acts: the same id and the same public key. */
export function primaryAgentLinkKeyTrusted(link: PrimaryAgentLinkRow, key: { kid: string; thumbprint: string }) {
  return trustedKeysOf(link)?.some((trusted) => trusted.kid === key.kid && trusted.thumbprint === key.thumbprint) ?? false;
}

/** Keeps the newest keys, never dropping the one that must stay (the key that signed). */
function boundedKeys(keys: PrimaryAgentLinkTrustedKey[], keep: string | null) {
  const unique: PrimaryAgentLinkTrustedKey[] = [];
  for (const key of keys) if (!unique.some((other) => other.kid === key.kid)) unique.push(key);
  while (unique.length > PRIMARY_AGENT_LINK_TRUSTED_KEYS_PER_HALF) {
    unique.splice(unique.findIndex((key) => key.kid !== keep), 1);
  }
  return unique;
}

/**
 * Records the trust decision on a half that has none yet: the other company's published link keys read now, from the
 * address on the half, each by id and thumbprint. A make or a remake reads them only once the other server confirmed
 * the half's first `hello`; a re-issue, an admin's own act of trust, reads them at once. Nothing is recorded when none
 * can be read, or when the half moved on while they were read; then the first `hello`, `stop` or message the half
 * verifies records the key that signed it (the first pairing). An act never records trust, and elapsed time adds nothing.
 */
export async function recordPrimaryAgentLinkTrustAtBind(db: Db, link: PrimaryAgentLinkRow, via: "make" | "reissue") {
  // Taken off the list, a server is not called any more, also not for its keys.
  if (!primaryAgentLinkServerApproved(db, link.peerServer)) return;
  const keys = await fetchKeySet(db, link.peerServer, link.peerCompanyId);
  const at = new Date().toISOString();
  const trusted = (keys ?? []).flatMap((key): PrimaryAgentLinkTrustedKey[] => {
    const thumbprint = primaryAgentLinkKeyThumbprint(key);
    return typeof key.kid === "string" && key.kid.length > 0 && key.kid.length <= 200 && thumbprint
      ? [{ kid: key.kid, thumbprint, via, vouchedBy: null, at }] : [];
  });
  if (trusted.length === 0) return;
  await db.update(primaryAgentLinks).set({ trustedKeys: boundedKeys(trusted, null), trustRecordedAt: new Date(), updatedAt: new Date() })
    .where(and(eq(primaryAgentLinks.companyId, link.companyId), eq(primaryAgentLinks.id, link.id), isNull(primaryAgentLinks.trustedKeys),
      // Keys read before a re-issue never stand in for the ones it reads.
      eq(primaryAgentLinks.stopGeneration, link.stopGeneration)));
}

/**
 * After a statement of another kind than `act` verified: with no trust decision yet, the key that signed it is
 * recorded (the first pairing), with the keys it vouches for; when the signing key is already trusted for acts (by
 * id and public key), the keys it lists and vouches for by thumbprint are added (a planned rotation's next key). A
 * key that is not trusted vouches for nothing, and a known id is never rebound to another key. Writes only on change.
 */
async function noteVerifiedKey(db: Db, link: PrimaryAgentLinkRow, signer: VerifiedKey, listed: Array<{ kid: string; thumbprint: string }>) {
  const trusted = trustedKeysOf(link);
  const at = new Date().toISOString();
  const vouched = (base: PrimaryAgentLinkTrustedKey[]) => listed
    .filter((key) => !base.some((known) => known.kid === key.kid))
    .map((key): PrimaryAgentLinkTrustedKey => ({ kid: key.kid, thumbprint: key.thumbprint, via: "succession", vouchedBy: signer.kid, at }));
  let next: PrimaryAgentLinkTrustedKey[] | null = null;
  if (trusted === null) {
    const first: PrimaryAgentLinkTrustedKey[] = [{ ...signer, via: "first_pairing", vouchedBy: null, at }];
    next = boundedKeys([...first, ...vouched(first)], signer.kid);
  } else if (primaryAgentLinkKeyTrusted(link, signer)) {
    const added = vouched(trusted);
    if (added.length > 0) next = boundedKeys([...trusted, ...added], signer.kid);
  }
  if (!next) return;
  const unchanged = trusted === null ? isNull(primaryAgentLinks.trustedKeys)
    : sql`${primaryAgentLinks.trustedKeys} = ${JSON.stringify(trusted)}::jsonb`;
  await db.update(primaryAgentLinks).set({ trustedKeys: next, trustRecordedAt: new Date(), updatedAt: new Date() })
    .where(and(eq(primaryAgentLinks.companyId, link.companyId), eq(primaryAgentLinks.id, link.id), unchanged));
}

/**
 * An act signed with a key that has no trusted path for this half: acts on the half wait for an instance admin's
 * re-issue (messages are not affected). Marked once, with one audit row; nothing else changes.
 */
async function markActsReissueNeeded(db: Db, link: PrimaryAgentLinkRow, kid: string) {
  if (link.actsReissueNeededAt) return;
  await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as Db;
    const [marked] = await tx.update(primaryAgentLinks).set({ actsReissueNeededAt: new Date(), updatedAt: new Date() })
      .where(and(eq(primaryAgentLinks.companyId, link.companyId), eq(primaryAgentLinks.id, link.id), isNull(primaryAgentLinks.actsReissueNeededAt)))
      .returning({ id: primaryAgentLinks.id });
    if (marked && actsReissueHook) await actsReissueHook(tx, link, kid);
  });
}

let actsReissueHook: ((db: Db, link: PrimaryAgentLinkRow, kid: string) => Promise<void>) | null = null;
/** The links layer writes the audit row for a half whose acts now wait for a re-issue. */
export function setPrimaryAgentLinkActsReissueHook(hook: (db: Db, link: PrimaryAgentLinkRow, kid: string) => Promise<void>) {
  actsReissueHook = hook;
}

/** The kinds this server accepts on the exchange, listed in its answer to a `hello`. */
export function primaryAgentLinkExchangeKinds(): string[] {
  return [...exchangeHandlers.keys()].sort();
}

async function verifyStatement(db: Db, statement: UnverifiedStatement, link: PrimaryAgentLinkRow, rawBody: Buffer, now: Date) {
  if (statement.claims.to_user !== link.userId) {
    throw new PrimaryAgentLinkTrustError("assertion_invalid", "The statement is for another person.");
  }
  return verifyStatementWithAnchor(db, statement, link, rawBody, now);
}

/** Include idle halves at startup, company by company. expiresAt already covers the last whole second of allowed skew. */
export async function purgeExpiredLinkStatements(db: Db) {
  const seen = primaryAgentLinkSeenStatements;
  const now = new Date();
  for (const companyId of await linkCompanyIds(db)) {
    await db.delete(seen).where(and(eq(seen.companyId, companyId), lt(seen.expiresAt, now)));
  }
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
): Promise<PrimaryAgentLinkExchangeAnswer | { half: PrimaryAgentLinkRow }> {
  const [current] = await tx.select().from(primaryAgentLinks)
    .where(and(eq(primaryAgentLinks.companyId, link.companyId), eq(primaryAgentLinks.id, link.id))).for("update");
  if (!current || current.peerServer !== link.peerServer) return refusal(404, "no_link", "No link matches.");
  // Budget a new act before even the replay insert. The claim transaction holds the company
  // budget lock through the audit insert; control messages never take that lock. Nor does a
  // status query or a run of an act this half already holds: neither adds an audit row, and a
  // refusal would tell the sender that a change made here was not.
  if (envelope.kind === "act" && envelope.attempt !== "status"
    && !(envelope.actId && await holdsReceivedAct(tx, current, envelope.actId))
    && !await hasActAuditRoom(tx, current)) {
    return refusal(429, PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES.auditLimit, "The lifetime act audit limit was reached.");
  }
  const seen = primaryAgentLinkSeenStatements;
  const forHalf = and(eq(seen.companyId, link.companyId), eq(seen.linkId, link.id));
  await tx.delete(seen).where(and(forHalf, lt(seen.expiresAt, new Date())));
  const rows = await tx.select().from(seen).where(forHalf);
  // Check again after reading the slots under the half lock. Even a concurrent startup sweep could
  // have removed this statement's slot while its copy waited; then the copy is no longer current.
  if (Math.floor(Date.now() / 1000) > claims.exp + PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS) {
    return refusal(401, "assertion_invalid", "The signed statement was refused.");
  }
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
    return { half: current };
  }
  // `hello` and `stop` are counted without the acts.
  const held = rows.filter((row) => row.kind !== "act");
  // A stop covers every older generation and its own generation's hellos. Keep all slots until expiry;
  // at capacity only a covered slot may be reused, and never at the cost of a shorter replay window.
  const latestStop = Math.max(-1, ...held.map((row) => Number(/^stop:(\d+):[a-f0-9]{64}$/.exec(row.jti)?.[1] ?? -1)));
  let reusable: typeof held[number] | undefined;
  for (const row of held) {
    const key = /^(hello|stop):(\d+):([a-f0-9]{64})$/.exec(row.jti);
    // A bare id from an earlier build has no generation of its own. Keep it until it expires if the
    // half no longer has a known peer generation; otherwise only a strictly later stop can supersede it.
    const priorKind = key?.[1];
    const priorGeneration = key ? Number(key[2]) : current.peerGeneration;
    if (priorGeneration !== null && (priorGeneration < latestStop || (priorGeneration === latestStop && priorKind === "hello"))) {
      reusable ??= row;
      continue; // The covering stop itself rejects a replay as stale, even across a re-issue.
    }
    if (key ? key[3] === id : row.jti === claims.jti) {
      return refusal(409, "statement_replayed", "This statement was already used.");
    }
    if (priorGeneration === null) continue;
    // Restart always advances the generation. A hello at the stopped generation cannot reopen the link.
    if (priorGeneration > generation || (priorGeneration === generation && priorKind === "stop" && kind === "hello")) {
      return refusal(409, "stale_generation", "This statement is older than one already seen.");
    }
    if (kind === "stop" && (priorGeneration < generation || priorKind === "hello")) {
      reusable ??= row;
      if (row.expiresAt > expiresAt) expiresAt = row.expiresAt;
    }
  }
  if (current.peerGeneration !== null && generation < current.peerGeneration) {
    return refusal(409, "stale_generation", "This statement is older than one already seen.");
  }
  const jti = `${kind}:${generation}:${id}`;
  if (held.length >= PRIMARY_AGENT_LINK_SEEN_STATEMENTS_PER_HALF) {
    if (!reusable) return refusal(429, "statement_limit", "Too many statements for this link; try again later.");
    if (reusable.expiresAt > expiresAt) expiresAt = reusable.expiresAt;
    const [updated] = await tx.update(seen).set({ jti, expiresAt })
      .where(and(forHalf, eq(seen.id, reusable.id))).returning({ id: seen.id });
    if (updated) return { half: current };
    // A startup sweep on another process removed the expired slot after our read. Still record the new id.
  }
  await tx.insert(seen).values({ companyId: link.companyId, linkId: link.id, jti, expiresAt });
  return { half: current };
}

export type PrimaryAgentLinkExchangeAnswer = { status: number; json: Record<string, unknown> };

export type PrimaryAgentLinkExchangeHandler = (input: {
  db: Db;
  link: PrimaryAgentLinkRow;
  claims: PrimaryAgentLinkAssertionClaims;
  envelope: PrimaryAgentLinkExchangeEnvelope;
  rawBody: Buffer;
  /** Acts consume their signed statement inside the receipt claim, before any dispatch. */
  admitAct?: (tx: Db) => Promise<PrimaryAgentLinkExchangeAnswer | null>;
  /** A message keeps the key that signed it only once it is accepted: in its own transaction, on the half as it is locked there. */
  noteKey?: (tx: Db, half: PrimaryAgentLinkRow) => Promise<void>;
}) => Promise<PrimaryAgentLinkExchangeAnswer>;

const exchangeHandlers = new Map<PrimaryAgentLinkExchangeKind, PrimaryAgentLinkExchangeHandler>();

/** Each layer adds what the exchange accepts: `hello` and `stop` with the links, `message` with messaging. */
export function registerPrimaryAgentLinkExchangeKind(kind: PrimaryAgentLinkExchangeKind, handler: PrimaryAgentLinkExchangeHandler) {
  exchangeHandlers.set(kind, handler);
}

/**
 * The account_link exchange verifies the claim's own recorded peer address before any half exists, so its
 * handler receives the pending claim row (not an existing half).
 */
export type PrimaryAgentAccountLinkExchangeHandler = (input: {
  db: Db;
  claim: PrimaryAgentAccountLinkRow;
  claims: PrimaryAgentLinkAssertionClaims;
  envelope: PrimaryAgentLinkExchangeEnvelope;
  rawBody: Buffer;
}) => Promise<PrimaryAgentLinkExchangeAnswer>;
let accountLinkExchangeHandler: PrimaryAgentAccountLinkExchangeHandler | null = null;
export function registerPrimaryAgentAccountLinkExchangeHandler(handler: PrimaryAgentAccountLinkExchangeHandler) {
  accountLinkExchangeHandler = handler;
}

/**
 * The local contact gate (instance guard, kill switch, company setting), checked before any key set is read or
 * any statement verified: when contact is off here, the call is refused `paused` and nothing is fetched.
 */
export type PrimaryAgentLinkContactGate = (db: Db, companyId: string) => Promise<PrimaryAgentLinkPeerRefusal | null>;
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

/** Why a statement did not verify: refused for good, or its keys could not be read just now (503, to be tried again). */
function statementRefusal(error: PrimaryAgentLinkTrustError) {
  return error.code === "server_error"
    ? refusal(503, "server_error", error.message)
    : refusal(401, "assertion_invalid", "The signed statement was refused.");
}

/**
 * The bootstrap exchange for a person's own link across two servers. The pending claim row on this server is
 * the anchor: the token hash finds it, and the statement must name its peer origin, peer company and peer user,
 * this company and this user. Its signing key is read from the claim's recorded peer_server (never the
 * statement's issuer), or no key is fetched at all. The handler then redeems the single-use claim once.
 */
async function handleAccountLinkExchangeWithOutcome(
  db: Db,
  statement: UnverifiedStatement,
  rawBody: Buffer,
): Promise<PrimaryAgentLinkExchangeOutcome> {
  const unauthenticated = (answer: PrimaryAgentLinkExchangeAnswer) => ({ answer, authenticated: false });
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawBody.toString("utf8"));
  } catch {
    return unauthenticated(refusal(422, "envelope_invalid", "The body is not JSON."));
  }
  const envelope = primaryAgentLinkExchangeEnvelopeSchema.safeParse(parsed);
  if (!envelope.success || envelope.data.kind !== "account_link" || envelope.data.kind !== statement.claims.kind) {
    return unauthenticated(refusal(422, "envelope_invalid", "The body is not a valid exchange envelope."));
  }
  const token = envelope.data.claimToken?.trim();
  if (!token) return unauthenticated(refusal(403, "claim_invalid", "A valid claim token is required."));
  const [claim] = await db.select().from(primaryAgentAccountLinks).where(and(
    eq(primaryAgentAccountLinks.companyId, statement.claims.to_company), eq(primaryAgentAccountLinks.claimTokenHash, sha256Hex(token)),
  ));
  if (!claim || !primaryAgentLinkServerApproved(db, statement.peerServer)) return unauthenticated(refusal(403, "claim_invalid", "The claim token is not valid."));
  if (statement.peerServer !== claim.peerServer || statement.peerCompanyId !== claim.peerCompanyId
    || statement.peerUserId !== claim.peerUserId || statement.claims.to_company !== claim.companyId
    || statement.claims.to_user !== claim.userId) {
    return unauthenticated(refusal(401, "assertion_invalid", "The signed statement was refused."));
  }
  const gate = contactGate ? await contactGate(db, claim.companyId) : null;
  if (gate) return unauthenticated(refusal(409, gate, gate === "stopped" ? "This link is stopped." : "This link is paused."));
  try {
    await verifyStatementWithAnchor(db, statement, {
      peerServer: claim.peerServer, peerCompanyId: claim.peerCompanyId,
    }, rawBody, new Date());
  } catch (error) {
    if (error instanceof PrimaryAgentLinkTrustError) return unauthenticated(statementRefusal(error));
    throw error;
  }
  if (!accountLinkExchangeHandler) {
    return { answer: refusal(422, "envelope_invalid", "This server does not accept that kind of call."), authenticated: true };
  }
  const answer = await accountLinkExchangeHandler({
    db, claim, claims: statement.claims, envelope: envelope.data, rawBody,
  });
  return { answer, authenticated: true };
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
  try {
    statement = readStatement(db, assertion);
  } catch (error) {
    if (error instanceof PrimaryAgentLinkTrustError) {
      return unauthenticated(error.code === "no_link"
        ? refusal(404, "no_link", "No link matches.")
        : refusal(401, "assertion_invalid", "The signed statement was refused."));
    }
    throw error;
  }
  if (statement.claims.kind === "account_link") {
    return handleAccountLinkExchangeWithOutcome(db, statement, rawBody);
  }
  const link = await findHalf(db, statement);
  if (!link) return unauthenticated(refusal(404, "no_link", "No link matches."));
  const gate = contactGate ? await contactGate(db, link.companyId) : null;
  if (gate) return unauthenticated(refusal(409, gate, gate === "stopped" ? "This link is stopped." : "This link is paused."));
  let signer: VerifiedKey;
  try {
    signer = await verifyStatement(db, statement, link, rawBody, new Date());
  } catch (error) {
    if (error instanceof PrimaryAgentLinkTrustError) return unauthenticated(statementRefusal(error));
    throw error;
  }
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
      const accepted = await acceptStatementOnce(tx, verified.link, verified.claims, verified.envelope);
      if (!("half" in accepted)) return accepted;
      // A re-issue advances the generation even if there were no keys to clear.
      // A statement verified before that boundary cannot supply the first key after it.
      const sameUnpairedHalf = verified.link.trustedKeys === null && verified.link.stopGeneration === accepted.half.stopGeneration;
      if (accepted.half.trustedKeys !== null || sameUnpairedHalf) {
        await noteVerifiedKey(tx, accepted.half, signer, statement.claims.link_keys ?? []);
      } else if (verified.envelope.kind === "hello") {
        // Never confirm without a first key. A fresh hello can establish trust
        // at the new generation. A stop still has to reach its handler.
        return refusal(409, "stale_generation", "The link changed while this hello was waiting.");
      }
      return handler({ db: tx, ...verified });
    });
    return { answer, authenticated: true };
  }
  if (envelope.data.kind === "act") {
    // Replay, trust and receipt admission share one transaction, not the route's
    // transactions. This leaves no committed slot on a concurrent last-budget miss.
    const admitAct = async (tx: Db) => {
      const accepted = await acceptStatementOnce(tx, verified.link, verified.claims, verified.envelope);
      if (!("half" in accepted)) return accepted;
      // Key trust and the acts-only mark can change without advancing the generations.
      const { half } = accepted;
      // Decided here whatever the sender checked: a half the person made carries no act, and is never marked for one.
      if (half.madeByKind !== "admin") {
        return refusal(403, PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES.linkNotAdminMade, "Acts need a link that an instance admin made.");
      }
      // No key was ever recorded, so there is none that this one could contradict. An act never records the first one:
      // the sender learns that it must say hello again, which does. A half that waits for a re-issue says so first.
      if (!half.actsReissueNeededAt && trustedKeysOf(half) === null) {
        return refusal(409, "stale_generation", "This half has no key for acts yet; say hello again first.");
      }
      if (half.actsReissueNeededAt || !primaryAgentLinkKeyTrusted(half, signer)) {
        if (trustedKeysOf(half) !== null) await markActsReissueNeeded(tx, half, signer.kid);
        return refusal(401, PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES.actsNeedReissue,
          "Acts on this link need an instance admin here to re-issue it.");
      }
      await noteVerifiedKey(tx, half, signer, statement.claims.link_keys ?? []);
      return null;
    };
    return { answer: await handler({ db, ...verified, admitAct }), authenticated: true };
  }
  // The half can have moved on since it was read. So the message's handler keeps the key, after it has compared the generations under the lock.
  const noteKey = (tx: Db, half: PrimaryAgentLinkRow) => noteVerifiedKey(tx, half, signer, statement.claims.link_keys ?? []);
  return { answer: await handler({ db, ...verified, noteKey }), authenticated: true };
}

const NEVER_CONNECTED = new Set(["ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN", "EHOSTUNREACH", "ENETUNREACH", "UND_ERR_CONNECT_TIMEOUT"]);
/** Whether a call failed before anything left this server. After any other failure the other server may have acted on it. */
function neverConnected(error: unknown, depth = 0): boolean {
  if (!error || typeof error !== "object" || depth > 4) return false;
  const { code, cause, errors } = error as { code?: unknown; cause?: unknown; errors?: unknown };
  if (typeof code === "string" && NEVER_CONNECTED.has(code)) return true;
  if (Array.isArray(errors) && errors.length > 0) return errors.every((one) => neverConnected(one, depth + 1));
  return neverConnected(cause, depth + 1);
}

/**
 * Sends one envelope from this half to the other: in this process when the other half lives here (after the
 * sender's transaction committed), else over guarded HTTP from the server process, never from a run's box.
 * Both ways carry the same bytes and the same statement. `status: 0` means no answer arrived;
 * `sent: false` beside it says that nothing left this server.
 */
export async function sendPrimaryAgentLinkEnvelope(
  db: Db,
  link: PrimaryAgentLinkRow,
  envelope: PrimaryAgentLinkExchangeEnvelope,
  /** The time the statement is signed for, when the caller stored it: its life then counts from there. */
  now?: Date,
  signal?: AbortSignal,
): Promise<PrimaryAgentLinkExchangeAnswer> {
  const body = JSON.stringify(envelope);
  const rawBody = Buffer.from(body, "utf8");
  if (rawBody.byteLength > PRIMARY_AGENT_LINK_EXCHANGE_MAX_BODY_BYTES) {
    return refusal(413, "body_too_large", "The request body is too large.");
  }
  // Taken off the list, a server is not called any more; what waits for it is tried again later, or runs out.
  if (!primaryAgentLinkServerApproved(db, link.peerServer)) return { status: 0, json: { code: "peer_server_not_approved", sent: false } };
  const { assertion } = await signPrimaryAgentLinkAssertion(db, { link, kind: envelope.kind, bodySha256: sha256Hex(rawBody), now });
  if (signal?.aborted) return { status: 0, json: { code: "unreachable" } };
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
      signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(TOTAL_TIMEOUT_MS)]) : AbortSignal.timeout(TOTAL_TIMEOUT_MS),
    }, guardedFetchOptions());
    return boundedAnswer(response.status, await readAnswerText(response, MAX_ANSWER_BYTES));
  } catch (error) {
    return { status: 0, json: { code: "unreachable", ...(neverConnected(error) ? { sent: false } : {}) } };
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
