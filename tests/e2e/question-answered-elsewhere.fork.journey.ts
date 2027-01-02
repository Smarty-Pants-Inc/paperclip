import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type Browser, type BrowserContext, type Page } from "@playwright/test";

// Ours. Two people have the same question open and one answers. Submit goes for the other once his page has read the
// card again; if he presses it before that, he is told that it is answered, and the first answer stays the only one.
test.setTimeout(240_000);
// One server for the file, so its tests run one after another in one worker.
test.describe.configure({ mode: "default" });

let server: ChildProcess | undefined;
let exited: Promise<unknown> | undefined;
let home = "";
let origin = "";
let owner: Awaited<ReturnType<BrowserContext["storageState"]>>;

/** The shared test server has no sign-in, and two people need it. Same built pages and launcher, own database. */
test.beforeAll(async ({ browser }) => {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  origin = `http://127.0.0.1:${address.port}`;
  home = await mkdtemp(path.join(tmpdir(), "answered-elsewhere-"));
  server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    stdio: "ignore",
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home,
      PAPERCLIP_CONFIG: path.join(home, "config.json"), PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback",
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0",
      PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
    },
  });
  exited = once(server, "exit");
  await expect.poll(async () => {
    if (server!.exitCode !== null) throw new Error(`Authenticated server exited: ${server!.exitCode}`);
    const response = await fetch(`${origin}/api/health`).catch(() => null);
    return response?.ok && (await response.json()).deploymentMode;
  }, { timeout: 120_000 }).toBe("authenticated");

  // The owner: the first account of a new server becomes its admin by a bootstrap invite.
  const context = await signUp(browser, "Person One");
  const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
    "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
    "--config", path.join(home, "config.json"), "--base-url", origin,
  ], { encoding: "utf8" }).trim();
  await call(context, "POST", `invites/${new URL(invite, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  owner = await context.storageState();
  await context.close();
});

test.afterAll(async () => {
  server?.kill("SIGTERM");
  await exited;
  if (home) await rm(home, { recursive: true, force: true });
});

async function call(context: BrowserContext, method: "GET" | "POST", route: string, data?: object) {
  const response = await context.request.fetch(`${origin}/api/${route}`, { method, headers: { Origin: origin }, data });
  expect(response.ok(), `${method} ${route}: ${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

async function newContext(browser: Browser, options: Parameters<Browser["newContext"]>[0] = {}) {
  // Service workers are blocked so that the reads the page makes can be held below.
  return browser.newContext({ ...options, serviceWorkers: "block" });
}

async function signUp(browser: Browser, name: string, options?: Parameters<Browser["newContext"]>[0]) {
  const context = await newContext(browser, options);
  await call(context, "POST", "auth/sign-up/email", { name, email: `${randomUUID()}@example.invalid`, password: randomUUID() });
  return context;
}

/** Two signed-in members of one company: its owner on a computer, and a second person on the given screen. */
async function twoPeople(browser: Browser, screen: Parameters<Browser["newContext"]>[0]) {
  const one = await newContext(browser, { storageState: owner });
  const session = await call(one, "GET", "auth/get-session");
  const company = await call(one, "POST", "companies", { name: `Shared questions ${randomUUID().slice(0, 8)}` });
  const join = await call(one, "POST", `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
  const two = await signUp(browser, "Person Two", screen);
  await call(two, "POST", `invites/${join.token}/accept`, { requestType: "human" });
  return { company, one, two, oneId: session.user.id as string };
}

/** A task with an open question that both people have on their screen, each with an own choice made. */
async function openQuestion(people: Awaited<ReturnType<typeof twoPeople>>, first: Page, second: Page, title: string) {
  const { company, one } = people;
  const task = await call(one, "POST", `companies/${company.id}/issues`, { title, status: "backlog" });
  const card = await call(one, "POST", `issues/${task.id}/interactions`, {
    kind: "ask_user_questions", title: "Lunch order", continuationPolicy: "none",
    payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [{
      id: "lunch", prompt: "What should we order?", required: true, answerMode: "single_select",
      options: [{ id: "soup", label: "Soup" }, { id: "salad", label: "Salad" }],
    }] } },
  });
  const url = `${origin}/${company.issuePrefix}/issues/${task.identifier}`;
  for (const [page, choice] of [[first, "Soup"], [second, "Salad"]] as const) {
    await page.goto(url);
    await page.getByRole("radio", { name: choice }).click();
    await expect(page.getByRole("button", { name: "Submit answers" })).toBeEnabled();
    await page.evaluate(() => { (window as Window & { notReloaded?: true }).notReloaded = true; });
  }
  return { task, card };
}

/** Only the first answer is saved, and the second person's open page shows it without a reload. */
async function expectFirstAnswerOnly(people: Awaited<ReturnType<typeof twoPeople>>, second: Page, question: { task: { id: string }; card: { id: string } }) {
  await expect(second.getByRole("button", { name: "Submit answers" })).toHaveCount(0);
  await expect(second.getByText("Answered questions")).toBeVisible();
  await expect(second.getByText("Soup", { exact: true })).toBeVisible();
  expect(await second.evaluate(() => (window as Window & { notReloaded?: true }).notReloaded)).toBe(true);
  const [card] = await call(people.one, "GET", `issues/${question.task.id}/interactions`);
  expect(card.status).toBe("answered");
  expect(card.resolvedByUserId).toBe(people.oneId);
  expect(card.result.answers).toEqual([{ questionId: "lunch", optionIds: ["soup"] }]);
  const activity = await call(people.one, "GET", `issues/${question.task.id}/activity`);
  expect(activity.filter((entry: { action: string }) => entry.action === "issue.thread_interaction_answered")).toHaveLength(1);
}

const screens = {
  computer: { viewport: { width: 1280, height: 800 } },
  phone: { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true },
};

for (const [device, screen] of Object.entries(screens)) {
  test(`a question somebody else answers loses its Submit by itself, and takes no second answer (${device})`, async ({ browser }) => {
    const people = await twoPeople(browser, screen);
    try {
      const first = await people.one.newPage(), second = await people.two.newPage();

      const watched = await openQuestion(people, first, second, "Lunch on Monday");
      await first.getByRole("button", { name: "Submit answers" }).click();
      await expectFirstAnswerOnly(people, second, watched);

      // He presses before his page has read the card again: his reads are held, as on a very slow line.
      const pressed = await openQuestion(people, first, second, "Lunch on Tuesday");
      let release = () => {};
      const held = new Promise<void>(resolve => { release = resolve; });
      await second.route("**/api/issues/*/interactions", async route => {
        if (route.request().method() === "GET") await held;
        await route.continue();
      });
      const saved = first.waitForResponse(response => response.url().endsWith("/respond"));
      await first.getByRole("button", { name: "Submit answers" }).click();
      expect((await saved).status()).toBe(200);
      await expect(second.getByRole("button", { name: "Submit answers" })).toBeEnabled();
      const refused = second.waitForResponse(response => response.url().endsWith("/respond"));
      await second.getByRole("button", { name: "Submit answers" }).click();
      expect((await refused).status()).toBe(409);
      await expect(second.getByText("Interaction has already been resolved.").first()).toBeVisible();
      release();
      await expectFirstAnswerOnly(people, second, pressed);
    } finally {
      await people.one.close();
      await people.two.close();
    }
  });
}
