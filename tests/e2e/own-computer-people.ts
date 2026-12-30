import { randomUUID } from "node:crypto";
import { expect, type Browser } from "@playwright/test";

export const BASE = `http://127.0.0.1:${process.env.PAPERCLIP_E2E_PORT ?? 3117}`;
const ORIGIN = "https://paperclip.test";
export const PROXY = { "x-forwarded-host": "paperclip.test", "x-forwarded-proto": "https" };

export type Json = Record<string, any>;
export type Answer = { status: number; json: Json };

export async function call(path: string, init: { method?: string; body?: unknown; headers?: Record<string, string> } = {}): Promise<Answer & { cookies: string[] }> {
  const response = await fetch(`${BASE}/api${path}`, { method: init.method ?? "GET",
    headers: { ...PROXY, ...(init.body === undefined ? {} : { "content-type": "application/json" }), ...init.headers },
    body: init.body === undefined ? undefined : JSON.stringify(init.body) });
  const text = await response.text();
  let json: Json = {};
  try { json = JSON.parse(text); } catch { json = { text }; }
  return { status: response.status, json, cookies: response.headers.getSetCookie() };
}

/** Somebody with a real account and session. */
export class Person {
  constructor(readonly cookie: string) {}
  static async signUp(name: string) {
    let answer!: Awaited<ReturnType<typeof call>>;
    // Everybody here has the same address, and the server takes only a few new accounts from one address in ten seconds.
    await expect.poll(async () => (answer = await call("/auth/sign-up/email", { method: "POST", headers: { origin: ORIGIN },
      body: { name, email: `${name.toLowerCase()}-${randomUUID().slice(0, 8)}@example.test`, password: randomUUID() } })).status, { timeout: 30_000 }).not.toBe(429);
    expect(answer.status, JSON.stringify(answer.json)).toBe(200);
    return new Person(answer.cookies.map(cookie => cookie.split(";")[0]).join("; "));
  }
  send(method: string, path: string, body?: unknown) { return call(path, { method, body, headers: { cookie: this.cookie, origin: ORIGIN } }); }
  async ok(method: string, path: string, body?: unknown) {
    const answer = await this.send(method, path, body);
    expect(answer.status, `${method} ${path} ${JSON.stringify(answer.json).slice(0, 300)}`).toBeLessThan(300);
    return answer.json;
  }
  async page(browser: Browser) {
    const context = await browser.newContext({ extraHTTPHeaders: PROXY });
    await context.addCookies(this.cookie.split("; ").map(pair => {
      const at = pair.indexOf("=");
      return { name: pair.slice(0, at), value: pair.slice(at + 1), domain: "127.0.0.1", path: "/", secure: pair.startsWith("__Secure-"), httpOnly: true, sameSite: "Lax" as const };
    }));
    // After five finished tasks Paperclip asks for a star, in a window over the page. It would take a click meant for the page.
    await context.addInitScript(() => window.localStorage.setItem("paperclip.github-star-prompt.seen", "test"));
    const page = await context.newPage();
    // The browser stands behind the same proxy as everybody else, and the server sees only the proxy's request.
    await page.route("**/api/**", async route => {
      try { await route.fulfill({ response: await route.fetch({ headers: { ...route.request().headers(), ...PROXY, origin: ORIGIN } }) }); }
      catch { /* The page closed with this request open. Uncaught, it would fail the next test. */ }
    });
    return page;
  }
}

/** A program on a computer asks. Without a company it is up to the person which one they mean. */
export async function request(clientName: string, companyId?: string, over: Json = {}, command = "claude"): Promise<Json> {
  let answer!: Awaited<ReturnType<typeof call>>;
  // Everybody here has the same address, and the server takes only twenty of these from one address in a minute.
  await expect.poll(async () => (answer = await call("/cli-auth/challenges", { method: "POST", body: { command, clientName,
    requestedAccess: "board", ...(companyId ? { requestedCompanyId: companyId } : {}), challengeKind: "own_computer", agentName: "Anna's helper", ...over } })).status, { timeout: 70_000 }).not.toBe(429);
  return answer.json;
}
export const at = (challenge: Json) => `/cli-auth/challenges/${challenge.id}?token=${encodeURIComponent(challenge.token)}`;
export const pageOf = (challenge: Json) => `/cli-auth/${challenge.id}?token=${encodeURIComponent(challenge.token)}`;
/** What the approval page shows this person, and the approval that names it again. */
export const targets = async (person: Person, challenge: Json) => (await person.ok("GET", at(challenge))).ownComputerTargets as Json[];
export const approve = (person: Person, challenge: Json, target: Json) => person.send("POST", `/cli-auth/challenges/${challenge.id}/approve`, { token: challenge.token,
  ownComputer: { companyId: target.companyId, agentId: target.agentId, replacesBindingId: target.connected?.bindingId ?? null } });
