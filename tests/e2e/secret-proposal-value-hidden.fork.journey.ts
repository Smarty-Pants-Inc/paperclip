import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";
import { removeTestHome } from "../helpers/remove-test-home.js";

// Ours. An agent proposes a new secret and a person decides on it in Settings, Secrets, Proposals. The page says that the
// value stays hidden, and neither shows nor receives its hash or its length: a short value can be guessed from either.
test.setTimeout(180_000);

const HIDDEN = "The value stays hidden and is saved exactly as the agent recorded it.";
const REASON = "The cleaning plan needs the door code.";
const COMPUTER = { width: 1280, height: 900 }, PHONE = { width: 390, height: 844 };

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

/** A company with an agent whose run proposes each of `values` as a new secret, with the run's own key. */
async function companyWithPlanner(request: APIRequestContext, origin: string, values: Record<string, string>) {
  const api = async (method: "GET" | "POST" | "PATCH", route: string, data?: object) =>
    json(await request.fetch(`${origin}/api/${route}`, { method, headers: { Origin: origin }, ...(data ? { data } : {}) }));
  const company = await api("POST", "companies", { name: `Cleaning ${randomUUID().slice(0, 8)}` });
  const proposals = Object.entries(values).map(([name, value]) => ({ kind: "secret", name, value, justification: REASON }));
  const run = `(async () => {
    for (const proposal of ${JSON.stringify(proposals)}) {
      const response = await fetch(process.env.PAPERCLIP_API_URL + "/api/agents/me/secret-proposals", { method: "POST",
        headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json" }, body: JSON.stringify(proposal) });
      if (!response.ok) throw new Error("The proposal was answered with " + response.status);
    }
  })();`;
  const agent = await api("POST", `companies/${company.id}/agents`, { name: "Planner", adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["-e", run] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
  const pending = async () => await api("GET", `companies/${company.id}/secret-proposals?status=pending`) as Array<{ id: string; proposedName: string }>;
  return {
    api, company, settings: `${origin}/${company.issuePrefix}/company/settings/secrets`,
    /** Runs the agent and gives the id of each proposal by its name. */
    async propose() {
      await api("POST", `agents/${agent.id}/heartbeat/invoke`, {});
      await expect.poll(async () => (await pending()).length, { timeout: 60_000 }).toBe(proposals.length);
      return Object.fromEntries((await pending()).map((row) => [row.proposedName, row.id]));
    },
  };
}

/** Everything the page is sent by the server from now on: the answers to its reads, and what comes live. */
function received(page: Page) {
  const answers: Array<Promise<string>> = [], live: string[] = [];
  page.on("response", (response) => {
    // A read that the page itself gave up, by leaving, has no body.
    if (response.url().includes("/api/")) answers.push(response.text().catch(() => ""));
  });
  page.on("websocket", (socket) => socket.on("framereceived", ({ payload }) => live.push(String(payload))));
  return { live, all: async () => [...await Promise.all(answers), ...live].join("\n") };
}

async function expectNothingOf(values: Record<string, string>, text: string) {
  expect(text, "the page read the proposals").toContain(REASON);
  for (const value of Object.values(values)) {
    expect(text.includes(createHash("sha256").update(value).digest("hex").slice(0, 10)), "the page was sent a value's hash").toBe(false);
  }
  expect(text).not.toContain("valueFingerprintSha256");
  expect(text).not.toContain("valueLength");
}

async function openProposals(page: Page, settings: string) {
  await page.goto(settings);
  // On a phone the tabs are one list to choose from.
  const tab = page.getByRole("tab", { name: /^Proposals/ }), list = page.getByRole("main").getByRole("combobox", { name: "Page section" });
  await expect(tab.or(list)).toBeVisible({ timeout: 45_000 });
  if (await list.isVisible()) await list.selectOption("proposals");
  else await tab.click();
}

async function expectValueHidden(page: Page, id: string) {
  const row = page.getByTestId(`proposal-${id}`);
  await expect(row.getByText(HIDDEN)).toBeVisible({ timeout: 30_000 });
  await expect(row.getByText(/fingerprint|sha256|\bbytes?\b/i)).toHaveCount(0);
  await expect(row.locator('[title*="sha256"]')).toHaveCount(0);
  return row;
}

for (const [device, viewport] of [["a computer", COMPUTER], ["a phone", PHONE]] as const) {
  test.describe(`on ${device}`, () => {
    test.use({ viewport, isMobile: viewport === PHONE, hasTouch: viewport === PHONE });

    test("the person who decides is told that the value stays hidden, and says yes to one proposal and no to another", async ({ page, request, baseURL }, info) => {
      const values = { "doors/front": "4711", "doors/back": "0815" };
      const f = await companyWithPlanner(request, baseURL!, values);
      const sent = received(page);
      const picture = (name: string) => page.screenshot({ path: info.outputPath(`${name}.png`) });
      await openProposals(page, f.settings);
      await expect(page.getByText("Nothing to review")).toBeVisible({ timeout: 30_000 });
      await picture("1-nothing-yet");

      // The page can show its first read before its live connection stands, and events aren't sent again.
      await expect.poll(async () => {
        await f.api("PATCH", `companies/${f.company.id}`, { description: `Heard live ${randomUUID()}` });
        return sent.live.some((frame) => frame.includes("company.updated"));
      }, { timeout: 60_000, intervals: [500] }).toBe(true);
      const ids = await f.propose();
      // The open page hears of the new entries in the company's history.
      await expect.poll(() => sent.live.filter((frame) => frame.includes("secret.proposal.created")).length, { timeout: 30_000 }).toBe(2);
      await openProposals(page, f.settings);
      const front = await expectValueHidden(page, ids["doors/front"]!), back = await expectValueHidden(page, ids["doors/back"]!);
      await front.scrollIntoViewIfNeeded();
      await picture("2-two-proposals");

      await front.getByRole("button", { name: "Approve and save secret" }).click();
      await expect(page.getByText("Secret approved")).toBeVisible();
      await expect(front).toHaveCount(0);
      await picture("3-after-a-yes");
      await back.getByRole("button", { name: "Reject" }).click();
      await back.getByRole("textbox", { name: /reason/i }).fill("We changed the lock.");
      await picture("4-a-no-with-its-reason");
      await back.getByRole("button", { name: "Reject" }).click();
      await expect(page.getByText("Proposal rejected")).toBeVisible();
      await expect(back).toHaveCount(0);
      await expect(page.getByText(/^Approved · /)).toBeVisible();
      await expect(page.getByText(/^Rejected · /)).toBeVisible();
      await picture("5-both-decided");

      const secrets = await f.api("GET", `companies/${f.company.id}/secrets`) as Array<{ name: string }>;
      expect(secrets.map((secret) => secret.name)).toEqual(["doors/front"]);
      await expectNothingOf(values, await sent.all());
    });
  });
}

/** The shared test server has no sign-in, so nobody there may only view. Same built pages and launcher, own database. */
async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "secret-proposal-viewer-"));
  const server = spawn(process.execPath, [
    "--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"),
    "--input-type=module", "-e", 'await import("./tests/e2e/start-e2e-server.ts"); process.send("ready");',
  ], {
    stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home,
      PAPERCLIP_CONFIG: path.join(home, "config.json"), PAPERCLIP_API_URL: origin,
      PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
    },
  });
  const exited = once(server, "exit");
  return {
    origin,
    ready: Promise.race([once(server, "message"), exited]),
    async stop() {
      server.kill("SIGTERM");
      await exited;
      removeTestHome(home);
    },
  };
}

test("a person who may only view is told the same, on a computer and on a phone, and cannot decide", async ({ page, playwright }, info) => {
  const values = { "doors/side": "1337" };
  const server = await authenticatedServer();
  const { origin } = server;
  const admin = await playwright.request.newContext();
  const post = async (request: APIRequestContext, route: string, data: object = {}) =>
    json(await request.post(`${origin}/api/${route}`, { headers: { Origin: origin }, data }));
  const signUp = (request: APIRequestContext, name: string) =>
    post(request, "auth/sign-up/email", { name, email: `${randomUUID()}@example.test`, password: randomUUID() });
  try {
    expect(await server.ready).toEqual(["ready"]);
    await signUp(admin, "Ari Admin");
    await post(admin, "bootstrap/claim");
    const f = await companyWithPlanner(admin, origin, values);
    const invite = await post(admin, `companies/${f.company.id}/invites`, { allowedJoinTypes: "human", humanRole: "viewer" });
    await signUp(page.request, "Vera Viewer");
    await post(page.request, `invites/${invite.token}/accept`, { requestType: "human" });
    const id = (await f.propose())["doors/side"]!;

    const sent = received(page);
    for (const [device, viewport] of [["computer", COMPUTER], ["phone", PHONE]] as const) {
      await page.setViewportSize(viewport);
      await openProposals(page, f.settings);
      const row = await expectValueHidden(page, id);
      await expect(row.getByText("Only organization admins can approve or reject this.")).toBeVisible();
      await expect(row.getByRole("button", { name: /Approve|Reject/ })).toHaveCount(0);
      await row.scrollIntoViewIfNeeded();
      await page.screenshot({ path: info.outputPath(`viewer-${device}.png`) });
    }
    await expectNothingOf(values, await sent.all());

    const refused = await page.request.post(`${origin}/api/companies/${f.company.id}/secret-proposals/${id}/approve`, { headers: { Origin: origin }, data: {} });
    expect(refused.status()).toBe(403);
  } finally {
    await admin.dispose();
    await server.stop();
  }
});
