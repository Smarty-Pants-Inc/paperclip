import { randomUUID } from "node:crypto";
import { test, expect, type Browser } from "@playwright/test";
import { OwnComputerWorker } from "./own-computer-worker";

const BASE = `http://127.0.0.1:${process.env.PAPERCLIP_E2E_PORT ?? 3117}`;
const ORIGIN = "https://paperclip.test";
const PROXY = { "x-forwarded-host": "paperclip.test", "x-forwarded-proto": "https" };

type Json = Record<string, any>;
type Answer = { status: number; json: Json };

async function call(path: string, init: { method?: string; body?: unknown; headers?: Record<string, string> } = {}): Promise<Answer & { cookies: string[] }> {
  const response = await fetch(`${BASE}/api${path}`, { method: init.method ?? "GET",
    headers: { ...PROXY, ...(init.body === undefined ? {} : { "content-type": "application/json" }), ...init.headers },
    body: init.body === undefined ? undefined : JSON.stringify(init.body) });
  const text = await response.text();
  let json: Json = {};
  try { json = JSON.parse(text); } catch { json = { text }; }
  return { status: response.status, json, cookies: response.headers.getSetCookie() };
}

/** Somebody with a real account and session. */
class Person {
  constructor(readonly cookie: string) {}
  static async signUp(name: string) {
    const answer = await call("/auth/sign-up/email", { method: "POST", headers: { origin: ORIGIN },
      body: { name, email: `${name.toLowerCase()}-${randomUUID().slice(0, 8)}@example.test`, password: randomUUID() } });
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
    const page = await context.newPage();
    // The browser stands behind the same proxy as everybody else.
    await page.route("**/api/**", route => route.continue({ headers: { ...route.request().headers(), ...PROXY, origin: ORIGIN } }));
    return page;
  }
}

test("a person connects their own computer, and only work that this person started reaches it", async ({ browser }) => {
  const admin = await Person.signUp("Admin");
  await admin.ok("POST", "/bootstrap/claim", {});
  // No agent may run on this server itself, and Muse stays off: this kind of agent has its own switch.
  await admin.ok("PATCH", "/instance/settings/experimental", { enableNativeRunner: true, enableOwnComputer: true, enableManagedSandboxOnly: true, enableAgentChat: true });
  const company = await admin.ok("POST", "/companies", { name: "Own computer" });
  const join = async (name: string, humanRole: string) => {
    const person = await Person.signUp(name);
    const invite = await admin.ok("POST", `/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole });
    await person.ok("POST", `/invites/${new URL(invite.inviteUrl, BASE).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
    return person;
  };
  const anna = await join("Anna", "admin"), bob = await join("Bob", "operator");

  // The program on the computer asks; Anna answers in her browser.
  const challenge = (await call("/cli-auth/challenges", { method: "POST", body: { command: "claude", clientName: "Anna's MacBook", requestedAccess: "board",
    requestedCompanyId: company.id, challengeKind: "own_computer", agentName: "Anna's helper" } })).json;
  const asked = () => call(`/cli-auth/challenges/${challenge.id}?token=${encodeURIComponent(challenge.token)}`);
  const page = await anna.page(browser);
  await page.goto(`/cli-auth/${challenge.id}?token=${encodeURIComponent(challenge.token)}`);
  await expect(page.getByRole("heading", { name: "Let Anna's MacBook work for Own computer?" })).toBeVisible();
  await expect(page.getByText("full user access")).toHaveCount(0);
  await page.getByRole("button", { name: "Allow", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Anna's MacBook is allowed" })).toBeVisible();
  const connected = (await asked()).json;
  expect(connected).toMatchObject({ status: "approved", isPersonsOwnAgent: true });
  expect(JSON.stringify(connected)).not.toContain(challenge.boardApiToken);
  const agentId = connected.agentId as string;
  expect((await anna.ok("GET", `/companies/${company.id}/primary-agent/me`)).primaryAgentId).toBe(agentId);

  const worker = new OwnComputerWorker(BASE, PROXY, challenge.boardApiToken, connected.bindingId).start();
  try {
    await expect.poll(async () => (await anna.ok("GET", `/agents/${agentId}`)).status, { timeout: 60_000 }).toBe("idle");
    const task = (who: Person, over: Json = {}) => who.send("POST", `/companies/${company.id}/issues`, { title: `Task ${randomUUID()}`,
      description: `Do ${randomUUID()}`, assigneeAgentId: agentId, status: "todo", ...over });
    const runs = async (id: string) => ((await admin.ok("GET", `/issues/${id}/runs`)) as unknown as Json[]).map(run => (run.runId ?? run.id) as string);
    const reached = async (id: string) => (await runs(id)).filter(run => worker.offered.has(run)).length;
    const annasTaskIsDone = async (over: Json = {}) => {
      const created = await task(anna, over);
      expect(created.status).toBe(201);
      await expect.poll(async () => (await anna.ok("GET", `/issues/${created.json.id}`)).status, { timeout: 90_000 }).toBe("done");
      expect(await reached(created.json.id)).toBe(1);
      return created.json.id as string;
    };

    const done = await annasTaskIsDone(), reopened = await annasTaskIsDone();
    const waiting = (await task(anna, { status: "backlog" })).json.id as string;

    // What a teammate and an admin can do to the agent and to its owner's tasks.
    expect((await bob.send("POST", `/issues/${done}/comments`, { body: "Please go on." })).status).toBe(201);
    expect((await bob.send("PATCH", `/issues/${reopened}`, { status: "todo" })).status).toBe(200);
    expect((await bob.send("PATCH", `/issues/${waiting}`, { status: "todo" })).status).toBe(200);
    const bobs = await task(bob), admins = await task(admin);

    // The agent does one piece of work at a time, in order. When Anna's next task is done, theirs had their turn.
    await annasTaskIsDone();
    expect(await reached(done)).toBe(1);
    expect(await reached(reopened)).toBe(1);
    expect(await reached(waiting)).toBe(0);
    for (const other of [bobs, admins]) if (other.status < 300) expect(await reached(other.json.id)).toBe(0);

    // The computer can check the rule itself: each offer names the person who started the turn.
    const owner = (await worker.query({ query: "identify" })).authorizingUserId;
    expect(worker.facts).toEqual(worker.facts.map(({ taskId }) => ({ taskId, startedByUserId: owner, messagesLeftOut: 0 })));
    expect(worker.facts.map(({ taskId }) => taskId)).toEqual(expect.arrayContaining([done, reopened]));

    // Their words stay, and Anna can take up the same tasks herself.
    expect(JSON.stringify(await anna.ok("GET", `/issues/${done}/comments`))).toContain("Please go on.");
    await anna.ok("PATCH", `/issues/${waiting}`, { status: "backlog" });
    await anna.ok("PATCH", `/issues/${waiting}`, { status: "todo" });
    await expect.poll(() => reached(waiting), { timeout: 90_000 }).toBe(1);

    // Another computer takes over: the older one's key ends in the same step.
    const second = (await call("/cli-auth/challenges", { method: "POST", body: { command: "claude", clientName: "Anna's new MacBook", requestedAccess: "board",
      requestedCompanyId: company.id, challengeKind: "own_computer", agentName: "Another name" } })).json;
    await expect.poll(async () => (await anna.ok("GET", `/issues/${waiting}`)).status, { timeout: 90_000 }).toBe("done");
    await anna.ok("POST", `/cli-auth/challenges/${second.id}/approve`, { token: second.token });
    await expect(worker.query({ query: "mailbox", after: 0 })).rejects.toMatchObject({ status: 401 });
    const again = (await call(`/cli-auth/challenges/${second.id}?token=${encodeURIComponent(second.token)}`)).json;
    expect(again.agentId, "the same person keeps the same agent").toBe(agentId);
  } finally {
    await worker.stop();
  }
});
