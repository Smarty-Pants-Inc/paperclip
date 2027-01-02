import { randomBytes, randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { readFile, readdir } from "node:fs/promises";
import { hashPassword } from "better-auth/crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authAccounts, authSessions, authUsers, companyMemberships, signInNotices, signInPlaces } from "@paperclipai/db";
import type { AttentionItem } from "@paperclipai/shared";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * A sign-in from an address and a browser that an account has both never used shows in the Inbox of the person and of the
 * organization's owners and admins. Real sign-ins over HTTP, real Inbox reads, real database.
 */
const ORIGIN = "http://127.0.0.1";
const CHROME_MAC = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36";
const FIREFOX_WINDOWS = "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:146.0) Gecko/20100101 Firefox/146.0";
type Server = Awaited<ReturnType<typeof startRunnerApiTestServer>>;
/** A browser: what it sends as its name, and its cookies. */
type Browser = { userAgent: string; cookies: Map<string, string> };
const browser = (userAgent = CHROME_MAC): Browser => ({ userAgent, cookies: new Map() });

if (!support.supported) console.warn(`Skipping sign-in notice tests: ${support.reason}`);
describe.skipIf(!support.supported)("a sign-in from a new place", () => {
  const environment = Object.fromEntries(["TRUST_PROXY", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "PAPERCLIP_AGENT_JWT_SECRET"].map(name => [name, process.env[name]]));
  let server: Server, blind: Server, companyId: string;

  beforeAll(async () => {
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.TRUST_PROXY = "loopback,uniquelocal";
    server = await startRunnerApiTestServer({ humanSessions: true });
    companyId = (await server.fixture()).companyId;
    delete process.env.TRUST_PROXY;
    blind = await startRunnerApiTestServer({ humanSessions: true });
  }, 180_000);
  afterAll(async () => {
    await server?.close();
    await blind?.close();
    for (const [name, value] of Object.entries(environment)) if (value === undefined) delete process.env[name]; else process.env[name] = value;
  }, 60_000);

  async function person(role: string | null, name: string, on = server, company = companyId) {
    const id = `person-${randomUUID()}`, password = `fixture-${randomUUID()}`, now = new Date();
    await on.db.insert(authUsers).values({ id, name, email: `${id}@fixture.invalid`, emailVerified: true, createdAt: now, updatedAt: now });
    await on.db.insert(authAccounts).values({ id: randomUUID(), issuer: "local:credential", accountId: id, providerId: "credential", userId: id, password: await hashPassword(password), createdAt: now, updatedAt: now });
    if (role) await on.db.insert(companyMemberships).values({ companyId: company, principalType: "user", principalId: id, status: "active", membershipRole: role });
    return { id, email: `${id}@fixture.invalid`, password };
  }
  async function send(from: Browser, method: string, path: string, options: { address?: string; body?: unknown; headers?: Record<string, string>; on?: Server } = {}) {
    const response = await fetch(`${(options.on ?? server).apiUrl}${path}`, {
      method, body: options.body === undefined ? undefined : JSON.stringify(options.body),
      headers: { origin: path.startsWith("/api/auth/") ? ORIGIN : (options.on ?? server).apiUrl, "user-agent": from.userAgent, cookie: [...from.cookies].map(pair => pair.join("=")).join("; "),
        ...(options.body === undefined ? {} : { "content-type": "application/json" }), ...(options.address ? { "x-forwarded-for": options.address } : {}), ...options.headers },
    });
    for (const line of response.headers.getSetCookie()) {
      const [pair = ""] = line.split(";"), cut = pair.indexOf("=");
      if (/max-age=0/i.test(line)) from.cookies.delete(pair.slice(0, cut)); else from.cookies.set(pair.slice(0, cut), pair.slice(cut + 1));
    }
    return response;
  }
  async function signIn(who: { email: string; password: string }, from: Browser, address: string, options: { headers?: Record<string, string>; on?: Server } = {}) {
    const response = await send(from, "POST", "/api/auth/sign-in/email", { address, body: { email: who.email, password: who.password }, ...options });
    expect(response.status, await response.clone().text()).toBe(200);
    return from;
  }
  async function notices(from: Browser, view = "mine", on = server, company = companyId): Promise<AttentionItem[]> {
    const response = await send(from, "GET", `/api/companies/${company}/attention?view=${view}`, { on });
    expect(response.status, await response.clone().text()).toBe(200);
    return ((await response.json()) as { items: AttentionItem[] }).items.filter(item => item.sourceKind === "sign_in_notice");
  }

  const forAccount = (userId: string, company = companyId) =>
    and(eq(signInNotices.companyId, company), eq(signInNotices.userId, userId));

  async function copyExistingSessions() {
    const folder = new URL("../../../packages/db/src/migrations/", import.meta.url);
    const step = (await readdir(folder)).find(name => name.endsWith("_sign_in_places.sql"))!;
    const statements = (await readFile(new URL(step, folder), "utf8")).split("--> statement-breakpoint");
    for (const statement of statements.filter(part => part.includes("INSERT INTO"))) await server.db.execute(sql.raw(statement));
  }

  /** Locks tables as a long maintenance step would, until the returned function is called. */
  async function hold(tables: string) {
    let release!: () => void, locked!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; }), ready = new Promise<void>(resolve => { locked = resolve; });
    const lock = server.db.transaction(async tx => {
      await tx.execute(sql.raw(`lock table ${tables} in access exclusive mode`));
      locked();
      await held;
    });
    await ready;
    return async () => { release(); await lock; };
  }

  it("rings only when the address and the browser are both new, and tells the person, the owner and the admin", async () => {
    const [ada, owner, admin, member] = [await person("member", "Ada"), await person("owner", "Olga"), await person("admin", "Adam"), await person("member", "Max")];
    const [ownerAt, adminAt, memberAt] = [await signIn(owner, browser(), "198.51.100.1"), await signIn(admin, browser(), "198.51.100.2"), await signIn(member, browser(), "198.51.100.3")];
    const laptop = await signIn(ada, browser(), "203.0.113.10");
    await send(laptop, "POST", "/api/auth/sign-out", { body: {} });
    // The same browser on the road, then another browser at home.
    await signIn(ada, laptop, "203.0.113.20");
    await signIn(ada, browser(FIREFOX_WINDOWS), "203.0.113.10");
    expect(await notices(laptop)).toEqual([]);

    // The same kind of browser on another computer, somewhere else: a stranger with the password.
    const stranger = await signIn(ada, browser(), "192.0.2.77");
    await signIn(ada, stranger, "192.0.2.77");
    const [own, ...more] = await notices(laptop);
    expect(more).toEqual([]);
    expect(own).toMatchObject({ severity: "high", subject: { title: "Was this you? New sign-in to your account", metadata: { userId: ada.id, address: "192.0.2.77", browser: "Chrome on macOS" } } });
    expect(own!.whyNow).toContain("From 192.0.2.77, with Chrome on macOS.");
    expect(own!.whyNow).toContain("change your password and tick “Sign out of my other devices”");
    for (const viewer of [ownerAt, adminAt]) expect((await notices(viewer)).map(item => item.subject.title)).toEqual(["New sign-in to Ada's account"]);
    for (const view of ["mine", "company", "unassigned", "all"]) expect(await notices(memberAt, view), view).toEqual([]);

    // The stranger clears it for Ada, and tries to clear it for everybody.
    const cleared = await send(stranger, "POST", `/api/companies/${companyId}/inbox-dismissals`, { body: { itemKey: own!.dismissalKey, fingerprint: own!.changeFingerprint } });
    expect(cleared.status).toBe(201);
    expect(await notices(laptop)).toEqual([]);
    for (const path of ["/archive", ""]) {
      const shared = await send(stranger, path ? "POST" : "PATCH", `/api/companies/${companyId}/decision-retention/sign_in_notice/${own!.subject.id}${path}`, { body: path ? {} : { keep: false } });
      expect(shared.status, path).toBe(404);
    }
    expect(await notices(ownerAt)).toHaveLength(1);
    expect(await notices(adminAt)).toHaveLength(1);

    // What the notice says to do works, and is no new place itself.
    const changed = await send(laptop, "POST", "/api/auth/change-password", { address: "203.0.113.99", body: { currentPassword: ada.password, newPassword: `new-${randomUUID()}`, revokeOtherSessions: true } });
    expect(changed.status).toBe(200);
    expect((await send(stranger, "GET", "/api/auth/get-session")).status).toBe(401);
    expect(await notices(ownerAt)).toHaveLength(1);
  }, 120_000);

  it("keeps each company's history from the time of sign-in, even after a suspension or departure", async () => {
    const { companyId: first, foreignCompanyId: second } = await server.fixture();
    const member = await person("member", "May", server, first);
    const owner = await signIn(await person("owner", "Owen", server, first), browser(), "192.0.2.1");
    const other = await signIn(await person("owner", "Olive", server, second), browser(), "192.0.2.2");
    const laptop = await signIn(member, browser(), "192.0.2.3");
    await signIn(member, browser(), "192.0.2.4");
    const addresses = async (viewer: Browser, company: string) =>
      (await notices(viewer, "mine", server, company)).map(item => item.subject.metadata?.address);
    const empty = async () => {
      for (const view of ["mine", "company", "all", "archived", "waiting", "unassigned"]) {
        expect(await notices(other, view, server, second), view).toEqual([]);
      }
      const summary = await send(other, "GET", `/api/companies/${second}/attention/summary`);
      expect(await summary.json()).toMatchObject({ countsBySourceKind: { sign_in_notice: 0 } });
    };
    await empty();
    await server.db.insert(companyMemberships).values({ companyId: second, principalType: "user", principalId: member.id, status: "active", membershipRole: "member" });
    await empty();
    expect(await addresses(laptop, second)).toEqual([]);
    await signIn(member, browser(), "192.0.2.5");
    expect(await addresses(owner, first)).toEqual(["192.0.2.5", "192.0.2.4"]);
    expect(await addresses(other, second)).toEqual(["192.0.2.5"]);
    const membership = and(eq(companyMemberships.companyId, first), eq(companyMemberships.principalId, member.id));
    await server.db.update(companyMemberships).set({ status: "suspended" }).where(membership);
    await signIn(member, browser(), "192.0.2.6");
    expect(await addresses(owner, first)).toEqual(["192.0.2.5", "192.0.2.4"]);
    await server.db.delete(companyMemberships).where(membership);
    await server.db.update(authUsers).set({ name: "New name" }).where(eq(authUsers.id, member.id));
    expect((await notices(owner, "mine", server, first)).map(item => item.subject.title)).toEqual(Array(2).fill("New sign-in to May's account"));
    expect(await addresses(other, second)).toEqual(["192.0.2.6", "192.0.2.5"]);
    for (const company of [first, second]) expect(await server.db.select().from(signInNotices).where(forAccount(member.id, company))).toHaveLength(2);
  }, 60_000);

  it("takes one IPv6 network for one place, and no address from the visitor's own words", async () => {
    const eve = await person("member", "Eve");
    const home = await signIn(eve, browser(), "2001:db8:1:2:aaaa::1");
    await signIn(eve, browser(), "2001:db8:1:2:bbbb::9");
    expect(await notices(home)).toEqual([]);
    // The front server adds the real address behind whatever the visitor wrote.
    await signIn(eve, browser(), "2001:db8:1:2:aaaa::1, 2001:db8:1:3::1", { headers: { "x-paperclip-client-address": "2001:db8:1:2:aaaa::1" } });
    expect((await notices(home)).map(item => item.subject.metadata?.address)).toEqual(["2001:db8:1:3::1"]);
  }, 60_000);

  it("counts the places of the sessions that exist when it arrives as known", async () => {
    const old = await person("member", "Old hand");
    const session = (ipAddress: string | null, userAgent: string | null) => ({ id: randomUUID(), token: randomUUID(), userId: old.id, ipAddress, userAgent, createdAt: new Date(), updatedAt: new Date(), expiresAt: new Date(Date.now() + 86_400_000) });
    await server.db.insert(authSessions).values([session("203.0.113.40", CHROME_MAC), session("2001:db8:9:9::5", null), session(null, "x".repeat(9_000)), session("not an address", "")]);
    await copyExistingSessions();
    await signIn(old, browser(FIREFOX_WINDOWS), "203.0.113.40");
    await signIn(old, browser("curl/8"), "2001:db8:9:9::77");
    await signIn(old, browser(CHROME_MAC), "192.0.2.1");
    const same = await signIn(old, browser(CHROME_MAC), "192.0.2.3");
    expect((await notices(same)).map(item => item.subject.metadata?.address)).toEqual(["192.0.2.3", "192.0.2.1"]);
    const at = await signIn(old, browser("curl/8"), "192.0.2.2");
    expect((await notices(at)).map(item => item.subject.metadata?.browser)).toEqual(["An unknown browser", "Chrome on macOS", "Chrome on macOS"]);

    // The longest account id an older database accepts doesn't stop the update.
    const id = randomBytes(2_004).toString("base64"), now = new Date();
    expect(id).toHaveLength(2_672);
    await server.db.insert(authUsers).values({ id, name: "Long id", email: `${randomUUID()}@fixture.invalid`, emailVerified: true, createdAt: now, updatedAt: now });
    await server.db.insert(authSessions).values({ ...session("203.0.113.41", CHROME_MAC), userId: id });
    await copyExistingSessions();
  }, 60_000);

  it("keeps a notice in sight however many others there are, and the Inbox open when they can't be read", async () => {
    const [quiet, busy, owner] = [await person("member", "Quiet"), await person("member", "Busy"), await person("owner", "Otto")];
    const at = await signIn(owner, browser(), "198.51.100.9");
    await signIn(quiet, browser(), "192.0.2.49");
    await signIn(quiet, browser(), "192.0.2.50");
    await signIn(busy, browser(), "198.51.100.1");
    for (let i = 1; i <= 101; i++) await signIn(busy, browser(), `192.0.2.${i}`);
    const counts = async () => (await (await send(at, "GET", `/api/companies/${companyId}/attention/summary?view=mine`)).json()) as { countsBySourceKind: Record<string, number> };
    const summary = await counts();
    const seen: AttentionItem[] = [];
    for (let cursor: string | null = null, page = 0; page < 20; page += 1) {
      const feed = (await (await send(at, "GET", `/api/companies/${companyId}/attention?view=mine&limit=100${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`)).json()) as { items: AttentionItem[]; nextCursor: string | null };
      seen.push(...feed.items.filter(item => item.sourceKind === "sign_in_notice"));
      cursor = feed.nextCursor;
      if (!cursor) break;
    }
    const of = (who: { id: string }) => seen.filter(item => item.subject.metadata?.userId === who.id).length;
    expect([of(quiet), of(busy)]).toEqual([1, 101]);
    expect(summary.countsBySourceKind.sign_in_notice).toBe(seen.length);

    const release = await hold("sign_in_notices");
    try {
      const began = Date.now();
      const response = await send(at, "GET", `/api/companies/${companyId}/attention?view=all`);
      const inbox = await response.json() as { items: AttentionItem[] };
      expect(inbox.items.some(item => item.sourceKind === "approval")).toBe(true);
      expect(inbox.items.some(item => item.sourceKind === "sign_in_notice")).toBe(false);
      expect(Date.now() - began).toBeLessThan(4_000);
    } finally { await release(); }
  }, 60_000);

  it("expires old notices and places, refreshing only the active account's 200 newest of each kind", async () => {
    const sam = await person("member", "Sam"), pat = await person("member", "Pat");
    for (const who of [sam, pat]) {
      await signIn(who, browser(), "192.0.2.1");
      await signIn(who, browser(), "192.0.2.2");
    }
    await server.db.insert(signInPlaces).values(Array.from({ length: 200 }, (_, i) => [
      { userId: sam.id, kind: "address" as const, value: `198.51.100.${i}` },
      { userId: sam.id, kind: "browser" as const, value: randomUUID() },
    ]).flat());
    const places = (who: typeof sam) => server.db.select().from(signInPlaces).where(eq(signInPlaces.userId, who.id));
    const home = await signIn(sam, browser(), "192.0.2.1");
    for (const kind of ["browser", "address"]) expect((await places(sam)).filter(p => p.kind === kind)).toHaveLength(200);
    expect((await places(sam)).some(p => p.value === "192.0.2.1")).toBe(true);
    await signIn(sam, home, "203.0.113.9");
    expect(await notices(home)).toHaveLength(1);
    for (const who of [sam, pat]) {
      await server.db.update(signInPlaces).set({ lastUsedAt: sql`now() - interval '401 days'` }).where(eq(signInPlaces.userId, who.id));
      await server.db.update(signInNotices).set({ lastSignInAt: sql`now() - interval '91 days'` }).where(forAccount(who.id));
    }
    expect(await notices(home)).toEqual([]);
    await signIn(sam, home, "203.0.113.9");
    expect((await notices(home)).map(item => item.subject.metadata?.address)).toEqual(["203.0.113.9"]);
    expect(await places(sam)).toHaveLength(2);
    expect(await places(pat)).toHaveLength(4);
    for (const who of [sam, pat]) expect(await server.db.select().from(signInNotices).where(forAccount(who.id))).toHaveLength(1);
  }, 60_000);

  it("learns where a session from before is used, so signing in again there is no news", async () => {
    const [ida, max] = [await person("member", "Ida"), await person("member", "Max")];
    const age = (who: { id: string }) => server.db.update(authSessions).set({ createdAt: new Date(Date.now() - 86_400_000 * 30) }).where(eq(authSessions.userId, who.id));
    const strip = (from: Browser) => { for (const name of from.cookies.keys()) if (name.endsWith("known_browser")) from.cookies.delete(name); };
    // Recreate the upgrade: two unmarked browsers, only one session older than the step.
    const [open, newer] = [browser(), browser()];
    await copyExistingSessions();
    for (const [who, from] of [[ida, open], [max, newer]] as const) {
      await signIn(who, from, "10.0.0.5");
      strip(from);
      await server.db.delete(signInNotices).where(forAccount(who.id));
      await server.db.delete(signInPlaces).where(eq(signInPlaces.userId, who.id));
      await server.db.insert(signInPlaces).values({ userId: who.id, kind: "address", value: "10.0.0.5" });
    }
    await age(ida);
    for (const from of [open, newer]) expect((await send(from, "GET", "/api/auth/get-session", { address: "203.0.113.60" })).status).toBe(200);
    expect([...open.cookies.keys()].filter(name => name.endsWith("known_browser"))).toHaveLength(1);
    // A session that began after that was looked at when it began. It teaches nothing.
    expect([...newer.cookies.keys()].filter(name => name.endsWith("known_browser"))).toEqual([]);

    await signIn(ida, open, "203.0.113.61");
    await signIn(ida, browser(FIREFOX_WINDOWS), "203.0.113.60");
    expect(await notices(open)).toEqual([]);
  }, 60_000);

  it("does not move the start of tracking when older places are gone", async () => {
    const company = (await blind.fixture()).companyId;
    const fresh = await person("member", "Lou", blind, company);
    const page = await signIn(fresh, browser(), "192.0.2.7", { on: blind });
    for (const name of page.cookies.keys()) if (name.endsWith("known_browser")) page.cookies.delete(name);
    await blind.db.delete(signInPlaces).where(eq(signInPlaces.userId, fresh.id));
    await signIn(fresh, browser(), "192.0.2.8", { on: blind });
    expect((await send(page, "GET", "/api/auth/get-session", { on: blind })).status).toBe(200);
    expect([...page.cookies.keys()].some(name => name.endsWith("known_browser"))).toBe(false);
  });

  it("lets a sign-in and an open page go on when its own tables are locked", async () => {
    const lea = await person("member", "Lea");
    const logs: Record<string, unknown>[] = [];
    const recorded = (event: unknown) => {
      const line = JSON.parse((event as { result: string }).result);
      if (/^could not (check whether|remember where|read the notices)/.test(line.msg)) logs.push(line);
    };
    const lines = channel("tracing:pino_asJson:end");
    const older = await person("member", "Vic");
    await copyExistingSessions();
    const page = await signIn(older, browser(), "192.0.2.9");
    await server.db.update(authSessions).set({ createdAt: sql`now() - interval '1 day'` }).where(eq(authSessions.userId, older.id));
    for (const name of page.cookies.keys()) if (name.endsWith("known_browser")) page.cookies.delete(name);
    const release = await hold("sign_in_places, sign_in_notices");
    lines.subscribe(recorded);
    const began = Date.now();
    try {
      const from = await signIn(lea, browser(), "203.0.113.80");
      expect((await send(page, "GET", "/api/auth/get-session", { address: "203.0.113.80" })).status).toBe(200);
      expect(Date.now() - began).toBeLessThan(4_000);
      expect(await notices(from)).toEqual([]);
    } finally {
      lines.unsubscribe(recorded);
      await release();
    }
    expect(logs.length).toBe(3);
    for (const line of logs) {
      expect(line.code).toBe("57014");
      expect(Object.keys(line).sort()).toEqual(["code", "hostname", "level", "msg", "pid", "time"]);
    }
  }, 60_000);

  it("goes by the browser alone, and says so, when the server can't see the visitor's address", async () => {
    const company = (await blind.fixture()).companyId;
    const kim = await person("owner", "Kim", blind, company);
    const known = await signIn(kim, browser(), "203.0.113.1", { on: blind });
    await signIn(kim, known, "203.0.113.2", { on: blind });
    expect(await notices(known, "mine", blind, company)).toEqual([]);
    await signIn(kim, browser(FIREFOX_WINDOWS), "203.0.113.1", { on: blind });
    const [notice, ...more] = await notices(known, "mine", blind, company);
    expect(more).toEqual([]);
    expect(notice!.whyNow).toContain("New browser: Firefox on Windows. This server can't see the address it came from.");
    expect((await blind.db.select().from(signInPlaces).where(eq(signInPlaces.userId, kim.id))).map(row => row.kind)).toEqual(["browser", "browser"]);

    const dismissed = await send(known, "POST", `/api/companies/${company}/inbox-dismissals`, { on: blind, body: { itemKey: notice!.dismissalKey, fingerprint: notice!.changeFingerprint } });
    expect(dismissed.status).toBe(201);
    expect(await notices(known, "mine", blind, company)).toEqual([]);
    await signIn(kim, browser(FIREFOX_WINDOWS), "203.0.113.1", { on: blind });
    const again = await notices(known, "mine", blind, company);
    expect(again).toHaveLength(1);
    expect(again[0]!.subject.id).toBe(notice!.subject.id);
    expect(again[0]!.changeFingerprint).not.toBe(notice!.changeFingerprint);
    expect(again[0]!.activityAt! > notice!.activityAt!).toBe(true);
    expect(again[0]!.whyNow).toContain("2 sign-ins");
    for (let time = 0; time < 5; time += 1) await signIn(kim, browser("curl/8"), "203.0.113.1", { on: blind });
    const cards = await notices(known, "mine", blind, company);
    expect(cards.map(item => item.subject.metadata?.browser)).toEqual(["An unknown browser", "Firefox on Windows"]);
    expect(cards[0]!.whyNow).toContain("5 sign-ins");
  }, 60_000);
});
