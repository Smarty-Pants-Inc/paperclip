import { randomInt, randomUUID } from "node:crypto";
import { setTimeout } from "node:timers/promises";
import { test as base, expect, type APIRequestContext, type BrowserContext, type Page } from "@playwright/test";

// What a Float journey needs before it begins: a new company, and made-up people who belong to it. Everything here goes
// through the product's own routes, and is closed again when the test ends.
//
//   import { expect, test } from "./float.shared";
//   test("a reader sees the task and cannot change it", async ({ float }) => {
//     const task = await float.owner.ok<{ id: string }>("POST", `/api/companies/${float.company.id}/issues`, { title: "Bake" });
//     const page = await float.reader.open("/issues");
//     await expect(page.getByRole("main")).toContainText("Bake");
//     expect(await float.reader.status("PATCH", `/api/issues/${task.id}`, { title: "Burn" })).toBe(403);
//   });

export { expect };
export type Person = {
  id: string;
  name: string;
  email: string;
  password: string;
  /**
   * Opens an address of this company, such as "/inbox", in this person's own browser: signed in, filmed, and at the
   * size of the project that runs. The first call starts the browser; each later one goes on in the same page.
   */
  open(path: string): Promise<Page>;
  /** Calls the product's API as this person. It throws unless the server accepts; the error names no invite's token. */
  ok<T = unknown>(method: string, url: string, data?: unknown): Promise<T>;
  /** The same call when a refusal is what counts: the status alone. */
  status(method: string, url: string, data?: unknown): Promise<number>;
};
export type Float = {
  company: { id: string; name: string; issuePrefix: string };
  /** An address in this company, for a link or for page.goto(). */
  url(path: string): string;
  /** A browser of somebody who has not signed in, on an empty page. */
  visitor(): Promise<Page>;
  owner: Person;
  member: Person;
  /** May read, and change nothing. */
  reader: Person;
  /** Runs the server, and is an owner of each test's company because only this person may create one. */
  admin: Person;
};

// The first person to sign up on a server claims it, once. So the same administrator serves every journey of a run.
const ADMIN = { name: "Ina Admin", email: "ina@example.test", password: "made-up-password-ina" };

export const test = base.extend<{ float: Float }>({
  float: async ({ browser, playwright }, use, testInfo) => {
    const baseURL = testInfo.project.use.baseURL!;
    const size = testInfo.project.use.viewport!;
    const calls: APIRequestContext[] = [];
    const browsers: BrowserContext[] = [];

    const newPage = async (storageState?: Awaited<ReturnType<APIRequestContext["storageState"]>>) => {
      const context = await browser.newContext({ storageState, recordVideo: { dir: testInfo.outputPath("videos"), size } });
      browsers.push(context);
      return context.newPage();
    };
    let prefix = "";
    const url = (path: string) => `/${prefix}${path}`;

    const arrive = async (who: typeof ADMIN): Promise<Person> => {
      const { name, email, password } = who;
      // A browser names its origin in each call that changes something, and the server checks it.
      const api = await playwright.request.newContext({ baseURL, extraHTTPHeaders: { origin: baseURL } });
      calls.push(api);
      const call = (method: string, address: string, data?: unknown) => api.fetch(address, { method, ...(data === undefined ? {} : { data }) });
      const ok = async <T,>(method: string, address: string, data?: unknown) => {
        let response = await call(method, address, data);
        // The server takes 20 invite calls a minute from one address, so seven quick journeys can meet that limit. It
        // says how long to wait, and nothing else is ever sent again.
        while (response.status() === 429 && address.startsWith("/api/invites/")) {
          await setTimeout(Number(response.headers()["retry-after"]) * 1000);
          response = await call(method, address, data);
        }
        if (!response.ok()) throw new Error(`${name}: ${method} ${address.replace(/\/invites\/[^/]+/, "/invites/<token>")} answered ${response.status()}`);
        const text = await response.text();
        return (text ? JSON.parse(text) : null) as T;
      };
      // Only the administrator can be there already, from an earlier journey on this server.
      const known = who === ADMIN && (await call("POST", "/api/auth/sign-in/email", { email, password })).ok();
      if (!known) await ok("POST", "/api/auth/sign-up/email", { name, email, password });
      const { user } = await ok<{ user: { id: string } }>("GET", "/api/auth/get-session");
      let page: Page | undefined;
      return {
        id: user.id, name, email, password, ok,
        status: async (method, address, data) => (await call(method, address, data)).status(),
        open: async (path) => {
          page ??= await newPage(await api.storageState());
          await page.goto(url(path));
          return page;
        },
      };
    };

    try {
      const admin = await arrive(ADMIN);
      const claimed = await admin.status("POST", "/api/bootstrap/claim", {});
      if (claimed !== 200 && claimed !== 409) throw new Error(`Claiming the test server answered ${claimed}`);

      const tag = randomUUID().slice(0, 8);
      // A task's number begins with the first three letters of its company, and with one letter more each time they are
      // taken. Three made-up letters keep the numbers short, however many companies a run has made.
      const letters = Array.from({ length: 3 }, () => "BCDFGHJKLMNPQRSTVWXZ"[randomInt(20)]).join("");
      const company = await admin.ok<Float["company"]>("POST", "/api/companies", { name: `${letters} Bakery` });
      prefix = company.issuePrefix;
      const invited = async (name: string, humanRole: "owner" | "operator" | "viewer") => {
        const first = name.split(" ")[0]!.toLowerCase();
        const person = await arrive({ name, email: `${first}-${tag}@example.test`, password: `made-up-password-${first}` });
        const invite = await admin.ok<{ token: string }>("POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole });
        await person.ok("POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
        return person;
      };
      await use({
        company, url, admin,
        visitor: () => newPage(),
        owner: await invited("Olga Owner", "owner"),
        member: await invited("Mia Member", "operator"),
        reader: await invited("Ravi Reader", "viewer"),
      });
    } finally {
      for (const context of browsers) {
        // Off the app first: it can reload itself, and Chrome never finishes closing a page in the middle of a reload.
        for (const page of context.pages()) await page.goto("about:blank").catch(() => {});
        await context.close();
      }
      for (const api of calls) await api.dispose();
    }
  },
});
