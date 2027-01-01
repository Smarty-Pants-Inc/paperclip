import { createHash, randomBytes } from "node:crypto";
import { BlockList, isIP } from "node:net";
import type { Request, Response } from "express";
import { and, eq, gt, inArray, isNull, lt, min, or, sql } from "drizzle-orm";
import { authSessions, signInNotices, signInPlaces, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";

/** Set by our own handler only, and only when the address is the visitor's own. A caller's copy is dropped. */
export const CLIENT_ADDRESS_HEADER = "x-paperclip-client-address";
const BROWSER_COOKIE = "known_browser";
const BROWSER_MARK = /^[A-Za-z0-9_-]{43}$/;
// 400 days, the longest a browser keeps a cookie. Each sign-in starts it anew.
const BROWSER_COOKIE_MAX_AGE = 400 * 24 * 60 * 60;
// A session lasts a week, so a browser that had one is back by then or signs in anew.
const OLDER_BROWSER_COUNTS_FOR = 30 * 24 * 60 * 60 * 1_000;
const FORWARDING_HEADERS = ["x-forwarded-for", "forwarded", "x-real-ip", "cf-connecting-ip", "true-client-ip"];

const LOOPBACK = new BlockList();
LOOPBACK.addSubnet("127.0.0.0", 8, "ipv4");
LOOPBACK.addAddress("::1", "ipv6");
const INTERNAL = new BlockList();
for (const [net, bits] of [["127.0.0.0", 8], ["10.0.0.0", 8], ["172.16.0.0", 12], ["192.168.0.0", 16], ["100.64.0.0", 10], ["169.254.0.0", 16]] as const) INTERNAL.addSubnet(net, bits, "ipv4");
INTERNAL.addAddress("::1", "ipv6");
INTERNAL.addSubnet("fc00::", 7, "ipv6");
INTERNAL.addSubnet("fe80::", 10, "ipv6");

function plainAddress(raw: string | undefined | null): string | null {
  const address = raw?.trim().replace(/%.*$/, "").replace(/^::ffff:(?=\d+\.)/i, "") ?? "";
  return isIP(address) ? address.toLowerCase() : null;
}

const listed = (list: BlockList, address: string) => list.check(address, isIP(address) === 6 ? "ipv6" : "ipv4");

/**
 * The visitor's own address, or null when this server cannot know it. Behind a front server that `TRUST_PROXY` does not name, every
 * visitor would seem to come from the front server, and with `TRUST_PROXY=true` a visitor could write any address. Both count as unknown.
 */
export function visitorAddress(req: Pick<Request, "ip" | "socket" | "headers" | "app">): string | null {
  const peer = plainAddress(req.socket?.remoteAddress);
  const address = plainAddress(req.ip);
  if (!address) return null;
  if (address !== peer) {
    const trusts: unknown = req.app?.get?.("trust proxy fn");
    if (typeof trusts === "function" && trusts("203.0.113.1", 1_000)) return null;
    return listed(LOOPBACK, address) ? null : address;
  }
  if (FORWARDING_HEADERS.some(name => req.headers[name] !== undefined)) return null;
  return listed(INTERNAL, address) ? null : address;
}

/** One household or office gets a whole /64 of IPv6 and its devices change address within it daily, so that is the place. */
function addressPlace(address: string): string {
  if (isIP(address) !== 6) return address;
  const [head = "", tail] = new URL(`http://[${address}]`).hostname.slice(1, -1).split("::");
  const left = head ? head.split(":") : [];
  const right = tail ? tail.split(":") : [];
  const groups = tail === undefined ? left : [...left, ...Array<string>(8 - left.length - right.length).fill("0"), ...right];
  return `${groups.slice(0, 4).join(":")}::/64`;
}

/** The browser in fixed words. The user agent is the visitor's own text, so none of it is shown. */
export function browserLabel(userAgent: string | null | undefined): string {
  const ua = userAgent ?? "";
  const browser = /\bEdg(?:e|A|iOS)?\//.test(ua) ? "Edge" : /\b(?:OPR|Opera)\//.test(ua) ? "Opera" : /\b(?:Firefox|FxiOS)\//.test(ua) ? "Firefox"
    : /\b(?:Chrome|CriOS|Chromium)\//.test(ua) ? "Chrome" : /\bSafari\//.test(ua) ? "Safari" : null;
  const system = /\biPhone\b/.test(ua) ? "iPhone" : /\biPad\b/.test(ua) ? "iPad" : /\bAndroid\b/.test(ua) ? "Android" : /\bCrOS\b/.test(ua) ? "ChromeOS"
    : /\bWindows\b/.test(ua) ? "Windows" : /\bMac(?:intosh| OS X)\b/.test(ua) ? "macOS" : /\bLinux\b/.test(ua) ? "Linux" : null;
  if (!browser) return system ? `An unknown browser on ${system}` : "An unknown browser";
  return system ? `${browser} on ${system}` : browser;
}

const markHash = (mark: string) => createHash("sha256").update(mark).digest("hex");
const userAgentHash = (userAgent: string | null | undefined) => createHash("md5").update(userAgent ?? "").digest("hex");
const STATEMENT_TIMEOUT = sql`set local statement_timeout = 500`;

/**
 * The browser has its mark from here on. Many people share one user agent, so the saved one of an older session lets one browser in
 * quietly and goes: a second browser of the same version is a new one.
 */
async function remember(db: Pick<Db, "insert" | "delete">, userId: string, browser: string, place: string | null, userAgent: string | null | undefined) {
  await db.insert(signInPlaces).values([
    { userId, kind: "browser" as const, value: browser },
    ...(place ? [{ userId, kind: "address" as const, value: place }] : []),
  ]).onConflictDoNothing();
  await db.delete(signInPlaces).where(and(eq(signInPlaces.userId, userId), eq(signInPlaces.kind, "user_agent"), eq(signInPlaces.value, userAgentHash(userAgent))));
}

type SignInContext = {
  path?: string;
  headers?: Headers;
  getCookie: (name: string) => string | null | undefined;
  setCookie: (name: string, value: string, attributes?: Record<string, unknown>) => unknown;
  context: { createAuthCookie: (name: string, attributes?: { maxAge?: number }) => { name: string; attributes: Record<string, unknown> } };
};

/**
 * Remembers where a new session comes from, and leaves a notice when neither its address nor its browser has been used with the account.
 * A failure here is logged and never stops the sign-in.
 */
export async function noteSignIn(db: Db, session: { userId: string; userAgent?: string | null }, ctx: SignInContext | null | undefined): Promise<void> {
  if (!ctx) return;
  try {
    const cookie = ctx.context.createAuthCookie(BROWSER_COOKIE, { maxAge: BROWSER_COOKIE_MAX_AGE });
    const sent = ctx.getCookie(cookie.name);
    const mark = sent && BROWSER_MARK.test(sent) ? sent : randomBytes(32).toString("base64url");
    ctx.setCookie(cookie.name, mark, cookie.attributes);

    const address = plainAddress(ctx.headers?.get(CLIENT_ADDRESS_HEADER));
    const place = address && addressPlace(address);
    const browser = markHash(mark);
    const userAgent = userAgentHash(session.userAgent);
    await db.transaction(async tx => {
      // The sign-in waits for this, so a locked table may hold it up for a moment only.
      await tx.execute(STATEMENT_TIMEOUT);
      const known = await tx.select({ kind: signInPlaces.kind, value: signInPlaces.value, createdAt: signInPlaces.createdAt }).from(signInPlaces)
        .where(and(eq(signInPlaces.userId, session.userId), or(eq(signInPlaces.kind, "address"), inArray(signInPlaces.value, [browser, userAgent]))));
      const knows = known.some(row => row.kind === "browser" ? row.value === browser
        : row.kind === "user_agent" ? Boolean(session.userAgent) && row.value === userAgent && Date.now() - row.createdAt.getTime() < OLDER_BROWSER_COUNTS_FOR
          : place !== null && plainAddress(row.value.replace(/\/64$/, "")) !== null && addressPlace(row.value.replace(/\/64$/, "")) === place);
      // The first sign-in of an account has nothing to compare with. Changing the password renews the session of somebody already signed in.
      const isFirst = async () => known.length === 0 && (await tx.select({ id: signInPlaces.id }).from(signInPlaces).where(eq(signInPlaces.userId, session.userId)).limit(1)).length === 0;
      if (!knows && ctx.path !== "/change-password" && !await isFirst()) {
        const label = browserLabel(session.userAgent);
        // Without an address, a program that keeps no cookies is new at every sign-in. One notice a day for its kind says it.
        const [said] = address ? [] : await tx.select({ id: signInNotices.id }).from(signInNotices).where(and(
          eq(signInNotices.userId, session.userId), isNull(signInNotices.address), eq(signInNotices.browser, label),
          gt(signInNotices.createdAt, sql`now() - interval '1 day'`),
        )).limit(1);
        if (!said) await tx.insert(signInNotices).values({ userId: session.userId, address, browser: label });
      }
      await remember(tx, session.userId, browser, place, session.userAgent);
    });
  } catch (err) {
    logger.error({ err, userId: session.userId }, "could not check whether a sign-in came from a new place");
  }
}

/**
 * A session from before sign-ins were remembered has no mark in its browser, and its saved address can be the front server's. The first
 * page it loads makes its browser and address known, so that signing in again there is no news. A newer session never gets here: its
 * sign-in was looked at.
 */
export async function rememberOlderSession(db: Db, req: Request, res: Response, session: { id: string; userId: string }): Promise<void> {
  try {
    const cookies = req.headers.cookie ?? "";
    const prefix = /(?:^|;\s*)([^;=\s]+\.)session_token=/.exec(cookies)?.[1];
    if (!prefix || cookies.includes(`${prefix}${BROWSER_COOKIE}=`)) return;
    const mark = randomBytes(32).toString("base64url");
    const address = visitorAddress(req);
    const learned = await db.transaction(async tx => {
      await tx.execute(STATEMENT_TIMEOUT);
      const [older] = await tx.select({ id: authSessions.id }).from(authSessions).where(and(
        eq(authSessions.id, session.id), eq(authSessions.userId, session.userId),
        lt(authSessions.createdAt, tx.select({ first: min(signInPlaces.createdAt) }).from(signInPlaces)),
      ));
      if (older) await remember(tx, session.userId, markHash(mark), address && addressPlace(address), req.headers["user-agent"]);
      return Boolean(older);
    });
    if (!learned) return;
    res.cookie(`${prefix}${BROWSER_COOKIE}`, mark, { httpOnly: true, sameSite: "lax", path: "/", secure: prefix.startsWith("__Secure-"), maxAge: BROWSER_COOKIE_MAX_AGE * 1_000 });
  } catch (err) {
    logger.warn({ err, userId: session.userId }, "could not remember where an open session is used");
  }
}
