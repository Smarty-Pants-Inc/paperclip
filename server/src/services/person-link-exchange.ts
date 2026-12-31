import { createPrivateKey, createPublicKey, randomUUID, sign, verify } from "node:crypto";
import { and, eq, lt, sql } from "drizzle-orm";
import { z } from "zod";
import { personLinkAudit, personLinkPins, personLinkReceipts, personLinkSigningKeys, type Db } from "@paperclipai/db";
import { localEncryptedProvider } from "../secrets/local-encrypted-provider.js";
import { generateClientKeyPair, jwkThumbprint } from "./tool-access/oauth/client-credentials.js";
import { guardedRemoteHttpFetch } from "./remote-http-fetch.js";
import {
  PRIMARY_AGENT_LINK_SERVERS_ENV, guardedFetchOptions, primaryAgentLinkOrigin, primaryAgentLinkOwnOrigin, primaryAgentLinkServerApproved, readAnswerText,
} from "./primary-agent-link-trust.js";

export const login = z.strictObject({
  id: z.string().min(1).max(256), name: z.string().max(512), email: z.string().max(512),
});
export const secret = z.string().regex(/^[a-zA-Z0-9_-]{43}$/);
export const choice = z.strictObject({ local: z.uuid(), remote: z.uuid() });
const publicKey = z.strictObject({
  kty: z.literal("EC"), crv: z.literal("P-256"), x: secret, y: secret, kid: secret,
});
const state = z.enum(["open", "waiting", "decided", "confirmed", "linked", "failed", "ended"]);
const call = z.discriminatedUnion("kind", [
  // A server with a newer release also sends `key` and `round`. This one has no use for them.
  z.strictObject({ kind: z.literal("approval"), next: publicKey.optional(), key: secret.optional(), round: z.uuid().optional() }),
  z.strictObject({ kind: z.literal("read"), id: z.uuid(), round: z.uuid(), code: secret, cookie: secret }),
  z.strictObject({ kind: z.literal("finish"), id: z.uuid(), account: login, other: login.shape.id, companies: z.array(choice).max(64) }),
  z.strictObject({ kind: z.literal("status"), id: z.uuid(), state }),
  z.strictObject({ kind: z.literal("cancel"), id: z.uuid() }),
  z.strictObject({ kind: z.literal("unlink"), id: z.uuid() }),
]);
export type LinkCall = z.infer<typeof call>;
export const outcome = z.strictObject({ id: z.uuid(), state });
const purpose = "paperclip.person-links.v1";
const statement = z.strictObject({
  purpose: z.literal(purpose), from: z.string().max(2048), to: z.string(), nonce: z.uuid(), at: z.number().int(),
  kid: secret, key: publicKey, request: call,
});
const path = "/api/person-links/exchange/";
const lifetime = 60_000;

// Fail closed until the call-serving process has applied its current list.
// A standby is not a start; on promotion its first request awaits this gate.
const ready = new WeakSet<Db>();
const starting = new WeakMap<Db, Promise<void>>();
export async function initializePersonLinks(db: Db) {
  if (ready.has(db)) return;
  const prior = starting.get(db);
  if (prior) return prior;
  const work = db.transaction(async tx => {
    const pins = await tx.select().from(personLinkPins).for("update");
    for (const pin of pins) {
      if (process.env[PRIMARY_AGENT_LINK_SERVERS_ENV]?.trim() && primaryAgentLinkServerApproved(db, pin.peer)) continue;
      await tx.delete(personLinkPins).where(eq(personLinkPins.peer, pin.peer));
      await tx.insert(personLinkAudit).values({ actor: "system", state: "key_forgotten", keyId: pin.keyId });
    }
  }).then(() => { ready.add(db); }).finally(() => starting.delete(db));
  starting.set(db, work);
  return work;
}

export function approved(db: Db, peer: string) {
  const own = primaryAgentLinkOwnOrigin(db);
  return !!own && peer !== own && primaryAgentLinkOrigin(peer) === peer && primaryAgentLinkServerApproved(db, peer);
}

async function ownKey(db: Db, slot = "active") {
  const active = () => db.select().from(personLinkSigningKeys).where(eq(personLinkSigningKeys.slot, slot));
  let [row] = await active();
  if (!row) {
    const generated = await generateClientKeyPair("ES256");
    const encrypted = await localEncryptedProvider.createSecret({ value: generated.privateKeyPem });
    await db.insert(personLinkSigningKeys).values({
      slot, keyId: generated.publicKey.keyId,
      publicJwk: { ...generated.publicKey.publicJwk }, privateKeyMaterial: encrypted.material,
    }).onConflictDoNothing();
    [row] = await active();
  }
  if (!row || jwkThumbprint(row.publicJwk) !== row.keyId) throw Error("Invalid server key");
  return row;
}

// The private half, opened with this server's master key and checked against its published ID.
async function privateKey(row: Awaited<ReturnType<typeof ownKey>>) {
  const key = createPrivateKey(await localEncryptedProvider.resolveVersion({ material: row.privateKeyMaterial, externalRef: null }));
  if (key.asymmetricKeyType !== "ec" || jwkThumbprint(createPublicKey(key).export({ format: "jwk" })) !== row.keyId) throw Error("Invalid server key");
  return key;
}

export async function published(db: Db, slot = "active") {
  const { publicJwk: { kty, crv, x, y }, keyId } = await ownKey(db, slot);
  return publicKey.parse({ kty, crv, x, y, kid: keyId });
}

async function postOrGet(db: Db, peer: string, suffix: string, body?: string) {
  if (!approved(db, peer)) throw Error("Unapproved server");
  const response = await guardedRemoteHttpFetch(peer + path + suffix, {
    method: body ? "POST" : "GET", headers: { "content-type": "application/json" },
    body, signal: AbortSignal.timeout(10_000),
  }, guardedFetchOptions());
  const text = await readAnswerText(response, 65536);
  if (response.status !== 200 || !text || !approved(db, peer)) throw Error("No exchange answer");
  return JSON.parse(text) as unknown;
}

type Pin = typeof personLinkPins.$inferSelect;
type Key = z.infer<typeof publicKey>;
const lookups = new WeakMap<Db, Map<string, { until: number; lookup: Promise<Key> }>>();

async function pinFor(db: Db, peer: string) {
  const [pin] = await db.select().from(personLinkPins).where(eq(personLinkPins.peer, peer));
  return pin;
}

// Bootstrap at the operator-listed origin only. Coalesce concurrent misses and
// retain a failed attempt for ten seconds. Never learn a key from the envelope.
async function bootstrap(db: Db, peer: string): Promise<Key> {
  let cache = lookups.get(db);
  if (!cache) lookups.set(db, cache = new Map());
  const now = Date.now();
  for (const [origin, entry] of cache) if (entry.until <= now) cache.delete(origin);
  const found = cache.get(peer);
  if (found) return found.lookup;
  const lookup = (async () => {
    const key = publicKey.parse(await postOrGet(db, peer, "key"));
    if (jwkThumbprint(key) !== key.kid) throw Error("Invalid server key");
    await db.transaction(async tx => {
      const [inserted] = await tx.insert(personLinkPins).values({ peer, keyId: key.kid, publicJwk: key })
        .onConflictDoNothing().returning();
      if (inserted) await tx.insert(personLinkAudit).values({ actor: "system", state: "key_pinned", keyId: key.kid });
    });
    const pin = await pinFor(db, peer);
    if (pin?.keyId !== key.kid) throw Error("Server key changed");
    cache.delete(peer);
    return key;
  })();
  cache.set(peer, { until: now + 10_000, lookup });
  return lookup;
}

function trusted(pin: Pin, kid: string) {
  const key = publicKey.safeParse(pin.keyId === kid ? pin.publicJwk : pin.successor);
  if (!key.success || key.data.kid !== kid || jwkThumbprint(key.data) !== kid) return null;
  return key.data;
}

async function promote(db: Db, pin: Pin, key: Key) {
  if (pin.keyId === key.kid) return;
  const [row] = await db.update(personLinkPins).set({ keyId: key.kid, publicJwk: key, successor: null })
    .where(and(eq(personLinkPins.peer, pin.peer), eq(personLinkPins.keyId, pin.keyId),
      sql`${personLinkPins.successor}->>'kid' = ${key.kid}`)).returning();
  if (!row && (await pinFor(db, pin.peer))?.keyId !== key.kid) throw Error("Server key changed");
}

// Before disclosing anything on a locally initiated call, check that the
// address still publishes the pin or its signed successor. An inbound call
// never causes this outbound check, and a bogus header cannot invalidate a pin.
async function checkDestination(db: Db, peer: string) {
  const pin = await pinFor(db, peer);
  if (!pin) return bootstrap(db, peer);
  if (pin.changedAt) throw Error("Server key changed");
  const advertised = publicKey.parse(await postOrGet(db, peer, "key"));
  const key = trusted(pin, advertised.kid);
  if (!key || jwkThumbprint(advertised) !== key.kid) {
    await db.update(personLinkPins).set({ changedAt: new Date() })
      .where(and(eq(personLinkPins.peer, peer), eq(personLinkPins.keyId, pin.keyId)));
    throw Error("Server key changed");
  }
  await promote(db, pin, key);
  return key;
}

// Rotation is an ordinary approval signed by the still-active key. Keep that
// key until every listed, previously pinned peer has accepted the successor.
// Losing an answer leaves the old key usable and the same proposal retryable.
export async function rotate(db: Db, step: "begin" | "complete" | "emergency", userId: string) {
  // Before anything reads the old key: this replaces it in whatever state it is.
  if (step === "emergency") {
    return db.transaction(async raw => {
      await raw.delete(personLinkSigningKeys);
      const replacement = await ownKey(raw as unknown as Db);
      await raw.insert(personLinkAudit).values({ actor: "person", userId, state: "key_emergency", keyId: replacement.keyId });
      return true;
    });
  }
  const active = await published(db);
  if (step === "begin") {
    const [prepared] = await db.select().from(personLinkSigningKeys).where(eq(personLinkSigningKeys.slot, "next"));
    if (prepared) return true;
    const pending = await ownKey(db, "next");
    await db.insert(personLinkAudit).values({ actor: "person", userId, state: "key_begin", keyId: pending.keyId });
    return true;
  }
  const [pending] = await db.select().from(personLinkSigningKeys).where(eq(personLinkSigningKeys.slot, "next"));
  if (!pending) return false;
  // Announce and use only a key that this server can sign with.
  const next = await privateKey(pending).then(() => published(db, "next")).catch(() => null);
  if (!next) return false;
  const peers = await db.select().from(personLinkPins);
  for (const { peer } of peers) {
    if (!approved(db, peer)) continue;
    const result = await send(db, peer, { kind: "approval", next });
    // The peer's link guard is independent of accepting a key transition.
    if (!z.strictObject({ approved: z.boolean().optional(), accepted: z.literal(next.kid) }).safeParse(result).success) return false;
  }
  return db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [old] = await tx.delete(personLinkSigningKeys).where(and(
      eq(personLinkSigningKeys.slot, "active"), eq(personLinkSigningKeys.keyId, active.kid),
    )).returning({ id: personLinkSigningKeys.keyId });
    if (!old) return false;
    const [updated] = await tx.update(personLinkSigningKeys).set({ slot: "active" })
      .where(and(eq(personLinkSigningKeys.slot, "next"), eq(personLinkSigningKeys.keyId, next.kid)))
      .returning({ id: personLinkSigningKeys.keyId });
    if (!updated) throw Error("Rotation was superseded");
    await tx.insert(personLinkAudit).values({ actor: "person", userId, state: "key_complete", keyId: next.kid });
    return true;
  });
}

export async function send(db: Db, peer: string, request: LinkCall): Promise<unknown> {
  try {
    if (!ready.has(db) || !approved(db, peer)) return null;
    await checkDestination(db, peer);
    const row = await ownKey(db);
    const key = await privateKey(row);
    const message = statement.parse({
      key: await published(db),
      purpose, from: primaryAgentLinkOwnOrigin(db), to: peer, nonce: randomUUID(), at: Date.now(), kid: row.keyId, request,
    });
    const bytes = Buffer.from(JSON.stringify(message));
    const signature = sign("sha256", bytes, { key, dsaEncoding: "ieee-p1363" });
    return await postOrGet(db, peer, message.request.kind, JSON.stringify({
      message: bytes.toString("base64url"), signature: signature.toString("base64url"),
    }));
  } catch {
    return null; // neither an HTTP error nor an unrecognised reply is a decision
  }
}

// A signed call that is not accepted is answered five seconds after it came in:
// half of the ten seconds the caller waits, so a first contact has time to read
// the key. Beyond the limit each new call ends the oldest one's wait, so waiting
// calls stay bounded and do not keep others out.
const refusalMs = 5_000;
const waitingLimit = 256;
const waiting = new Set<() => void>();

function refusalTime() {
  let end = () => {};
  const due = new Promise<null>(resolve => { end = () => resolve(null); });
  const timer = setTimeout(end, refusalMs);
  waiting.add(end);
  if (waiting.size > waitingLimit) {
    const [oldest] = waiting;
    waiting.delete(oldest!);
    oldest!();
  }
  return { due, done() { clearTimeout(timer); waiting.delete(end); } };
}

export async function authenticate(db: Db, kind: string, body: unknown) {
  const envelope = z.strictObject({ message: z.string().max(65536), signature: z.string().length(86) }).parse(body);
  const bytes = Buffer.from(envelope.message, "base64url");
  const signed = statement.parse(JSON.parse(bytes.toString("utf8")));
  const { request, to, kid, key, at } = signed;
  const signature = Buffer.from(envelope.signature, "base64url");
  const verifies = (jwk: Key) => verify("sha256", bytes, {
    key: createPublicKey({ key: jwk, format: "jwk" }), dsaEncoding: "ieee-p1363",
  }, signature);
  // Refuse a wrong kind, address, time or signature at once. Require a
  // structurally valid, self-consistent signature before fetching. Possession
  // alone never establishes the first pin.
  if (kind !== request.kind || to !== primaryAgentLinkOwnOrigin(db) || Math.abs(Date.now() - at) > lifetime
    || key.kid !== kid || jwkThumbprint(key) !== kid || !verifies(key)) return null;
  const { due, done } = refusalTime();
  try {
    return await Promise.race([accept(db, signed, verifies, due).catch(() => null).then(call => call ?? due), due]);
  } finally { done(); }
}

async function accept(db: Db, { request, from, kid, at, nonce }: z.infer<typeof statement>,
  verifies: (jwk: Key) => boolean, due: Promise<null>) {
  // Keep this order: the pin, then the list.
  const pin = await pinFor(db, from);
  if (!approved(db, from) || pin?.changedAt) return null;
  // A lookup that takes longer than the answer still saves the key for the next call.
  const verified = pin ? trusted(pin, kid) : await Promise.race([bootstrap(db, from), due]);
  if (!verified || verified.kid !== kid || !verifies(verified)) return null;
  const now = new Date();
  if (now.getTime() > at + lifetime) return null;
  await db.delete(personLinkReceipts).where(lt(personLinkReceipts.expiresAt, now));
  const [fresh] = await db.insert(personLinkReceipts).values({ nonce, expiresAt: new Date(at + lifetime) })
    .onConflictDoNothing().returning();
  if (!fresh) return null;
  if (pin) await promote(db, pin, verified);
  if (request.kind === "approval" && request.next) {
    const next = request.next;
    if (jwkThumbprint(next) !== next.kid || next.kid === kid) return null;
    createPublicKey({ key: next, format: "jwk" });
    const [accepted] = await db.update(personLinkPins).set({ successor: next }).where(and(
      eq(personLinkPins.peer, from), eq(personLinkPins.keyId, kid),
      sql`(${personLinkPins.successor} is null or ${personLinkPins.successor}->>'kid' = ${next.kid})`,
    )).returning({ peer: personLinkPins.peer });
    if (!accepted) return null;
  }
  return { peer: from, request };
}
