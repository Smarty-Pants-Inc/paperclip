import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { expect, test, type APIResponse, type Browser, type BrowserContext, type Page } from "@playwright/test";

// Two owners of a company: Ann works at a computer, Ben has the same pages open on a computer and on a phone.
// One presses Emergency STOP or Resume, and the other sees it without a reload. The server, the database, the Runner and
// the pages are real. Only the model behind the agents and the company that rents out computers are made up.
// Writes: two people, and for each test companies of its own, on the throwaway server of this config.

const BASE = `http://127.0.0.1:${process.env.PAPERCLIP_E2E_PORT ?? 3199}`;
const gate = process.env.STOP_SEND_GATE!;
const headers = { origin: BASE };
const DEVICES = {
  computer: { viewport: { width: 1440, height: 900 } },
  phone: { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true },
};
type Device = keyof typeof DEVICES;

const STOPPED = "The company is stopped. Messages will wait until it resumes.";
const RESUMING = "Work is resuming. Your agent will continue automatically.";
const FINISHING = "The company has resumed. This agent is still finishing up.";
const ALREADY = "Someone already resumed the company. You don't need to do anything.";
const ALL_STOPPED = /^Company stopped/;

async function json<T = any>(answer: Promise<APIResponse>): Promise<T> {
  const response = await answer;
  // The status only: a body can hold an invite's token, and this message goes into the report.
  expect(response.ok(), `${new URL(response.url()).pathname.replace(/pcp_[\w-]+/, "…")}: ${response.status()}`).toBe(true);
  return response.json();
}

/** Somebody with an account, signed in on a computer and on a phone. */
class Person {
  private constructor(private readonly browser: Browser, private readonly devices: Record<Device, BrowserContext>) {}
  static async signUp(browser: Browser, name: string) {
    const context = await browser.newContext({ baseURL: BASE });
    await json(context.request.post("/api/auth/sign-up/email", { headers,
      data: { name, email: `${name.toLowerCase()}-${randomUUID()}@example.test`, password: randomUUID() } }));
    const session = await context.storageState();
    await context.close();
    return Person.back(browser, session);
  }
  static async back(browser: Browser, storageState: Awaited<ReturnType<BrowserContext["storageState"]>>) {
    const on = async (device: Device) => {
      const context = await browser.newContext({ baseURL: BASE, storageState, ...DEVICES[device] });
      // After a few finished tasks the app asks for a star, in a window over the page.
      await context.addInitScript(() => localStorage.setItem("paperclip.github-star-prompt.seen", "test"));
      return context;
    };
    return new Person(browser, { computer: await on("computer"), phone: await on("phone") });
  }
  send = (method: string, to: string, data?: object) => this.devices.computer.request.fetch(`/api${to}`, { method, headers, data });
  get = (to: string) => json(this.send("GET", to));
  post = (to: string, data: object = {}) => json(this.send("POST", to, data));
  patch = (to: string, data: object) => json(this.send("PATCH", to, data));
  session = () => this.devices.computer.storageState();
  async open(to: string, device: Device = "computer", before?: (page: Page) => Promise<unknown>) {
    const page = await this.devices[device].newPage();
    await before?.(page);
    await page.goto(to);
    return page;
  }
  async closePages() { for (const context of Object.values(this.devices)) for (const page of context.pages()) await page.close(); }
  async leave() { for (const context of Object.values(this.devices)) await context.close(); }
}

let ann: Person, ben: Person;
test.beforeAll(async ({ browser }) => {
  // Only the first person can claim a new server. After a failed test the next ones run in a new process, with the same Ann.
  const saved = path.join(gate, "ann.json");
  if (fs.existsSync(saved)) ann = await Person.back(browser, JSON.parse(fs.readFileSync(saved, "utf8")));
  else {
    ann = await Person.signUp(browser, "Ann");
    await ann.post("/bootstrap/claim");
    fs.writeFileSync(saved, JSON.stringify(await ann.session()), { mode: 0o600 });
    await ann.patch("/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true });
  }
  ben = await Person.signUp(browser, "Ben");
});
test.afterEach(async () => { await ann.closePages(); await ben.closePages(); });
test.afterAll(async () => { await ann?.leave(); await ben?.leave(); });

async function join(person: Person, companyId: string, humanRole: string) {
  const invite = await ann.post(`/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole });
  await person.post(`/invites/${invite.token}/accept`, { requestType: "human" });
}

/** A company with two owners. Ben's agents are his own. */
async function printShop() {
  const company = await ann.post("/companies", { name: `Print shop ${randomUUID().slice(0, 8)}` });
  await join(ben, company.id, "owner");
  const at = (to: string) => `/${company.issuePrefix}${to}`;
  const agent = async (name: string) => {
    const made = await ben.post(`/companies/${company.id}/agents`, { name, adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    await expect.poll(async () => (await ben.get(`/agents/${made.id}`)).status, { message: `${name} is ready`, timeout: 60_000 }).toBe("idle");
    return made as { id: string; name: string };
  };
  const task = (who: { id: string }, title: string) =>
    ben.post(`/companies/${company.id}/issues`, { title, status: "todo", assigneeAgentId: who.id }) as Promise<{ id: string; identifier: string }>;
  /** The starts of an agent, the oldest first. */
  const runs = async (who: { id: string }): Promise<Array<{ id: string; status: string }>> =>
    (await ann.get(`/companies/${company.id}/heartbeat-runs`)).filter((run: any) => run.agentId === who.id)
      .sort((a: any, b: any) => a.createdAt.localeCompare(b.createdAt));
  const statuses = async (who: { id: string }) => (await runs(who)).map(run => run.status);
  /** The model has the agent's words in hand, not only the server a row. */
  const atWork = async (who: { id: string }, before = 0) => {
    await expect.poll(async () => (await statuses(who)).slice(before), { message: "the agent is at work", timeout: 60_000 }).toEqual(["running"]);
    const { id } = (await runs(who))[before]!;
    await expect.poll(async () => JSON.stringify(await ann.get(`/heartbeat-runs/${id}/events`)).includes("Working on it."),
      { message: "the model answers", timeout: 60_000 }).toBe(true);
  };
  return { id: company.id as string, at, agent, task, runs, statuses, atWork };
}

const stopButton = (page: Page) => page.getByRole("button", { name: "Emergency STOP", exact: true });
const resumeButton = (page: Page) => page.getByRole("button", { name: "Resume company", exact: true });
const resumeAgent = (page: Page) => page.getByRole("button", { name: "Resume agent", exact: true });
const retry = (page: Page) => page.getByRole("button", { name: "Retry", exact: true });

async function write(page: Page, text: string) {
  await page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first().fill(text);
  await page.getByTestId("task-chat-composer-send").click();
}

async function pressStop(page: Page) {
  await stopButton(page).click();
  await page.getByRole("button", { name: "Stop everything now" }).click();
  await expect(resumeButton(page)).toBeVisible();
}

/** The same address on Ben's computer and on his phone, each with its live connection. A mark shows later that nobody has loaded the page again. */
async function onBoth(shop: { id: string; at: (to: string) => string }, to: string) {
  const pages = await Promise.all((Object.keys(DEVICES) as Device[]).map(async device => {
    let connected!: Promise<unknown>;
    const page = await ben.open(shop.at(to), device, async page => {
      connected = page.waitForEvent("websocket", socket => socket.url().endsWith(`/companies/${shop.id}/events/ws`))
        .then(socket => socket.waitForEvent("framereceived"));
    });
    await connected;
    await page.evaluate(() => { (window as any).sameDocument = true; });
    return page;
  }));
  return {
    pages,
    /** What holds on each of the two. */
    each: async (check: (page: Page) => Promise<unknown>) => { for (const page of pages) await test.step(page === pages[1] ? "phone" : "computer", () => check(page)); },
    notReloaded: async () => { for (const page of pages) expect(await page.evaluate(() => (window as any).sameDocument)).toBe(true); },
  };
}

test("one owner presses STOP: the other one sees it, and nothing starts until somebody resumes", async ({ browser }, info) => {
  const shop = await printShop();
  const finch = await shop.agent("Finch"), wren = await shop.agent("Wren"), swift = await shop.agent("Swift");
  // Ben has paused Swift himself before.
  await ben.post(`/agents/${swift.id}/pause`);
  const leaflets = await shop.task(finch, "Print the leaflets");
  await shop.atWork(finch);

  const settings = await onBoth(shop, "/company/settings");
  const task = await onBoth(shop, `/issues/${leaflets.identifier}`);
  const chat = await onBoth(shop, `/chats/${wren.id}`);
  const pausedChat = await onBoth(shop, `/chats/${swift.id}`);
  await settings.each(page => expect(stopButton(page)).toBeVisible());
  await pausedChat.each(page => expect(resumeAgent(page)).toBeVisible());

  const annsSettings = await ann.open(shop.at("/company/settings"));
  await pressStop(annsSettings);

  await settings.each(async page => {
    await expect(page.getByText(ALL_STOPPED)).toBeVisible();
    await expect(resumeButton(page)).toBeEnabled();
    await expect(stopButton(page)).toHaveCount(0);
  });
  for (const place of [task, chat, pausedChat]) await place.each(async page => {
    await expect(page.getByText(STOPPED)).toBeVisible();
    await expect(resumeAgent(page), "an agent can't be resumed by itself now").toHaveCount(0);
  });
  await expect.poll(() => shop.statuses(finch)).toEqual(["cancelled"]);

  await test.step("the server starts nothing", async () => {
    await write(task.pages[1]!, "Blue paper, please.");
    await write(chat.pages[0]!, "Is there paper left?");
    await task.each(async page => {
      await expect(page.getByText("Blue paper, please.")).toBeVisible();
      await expect(page.getByText("Company is not active Your message is saved.")).toBeVisible();
    });
    await chat.each(page => expect(page.getByText("Is there paper left?")).toBeVisible());
    expect((await ben.send("POST", `/agents/${wren.id}/heartbeat/invoke`)).status()).toBe(409);
    await shop.task(wren, "Fold the leaflets");
    // The same work, asked for later in a company that isn't stopped, has begun. So this server had its chance to start the other.
    const other = await printShop(), robin = await other.agent("Robin");
    await other.task(robin, "Fold the leaflets");
    await other.atWork(robin);
    expect(await shop.statuses(finch)).toEqual(["cancelled"]);
    expect(await shop.statuses(wren)).toEqual([]);
  });

  await test.step("somebody who may only look can neither resume nor stop", async () => {
    const cara = await Person.signUp(browser, "Cara");
    await join(cara, shop.id, "viewer");
    expect((await cara.send("POST", `/companies/${shop.id}/emergency-resume`, {})).status()).toBe(403);
    expect((await cara.send("POST", `/companies/${shop.id}/emergency-stop`, {})).status()).toBe(403);
    await cara.leave();
    expect(await ann.get(`/companies/${shop.id}/stop-status`)).toMatchObject({ emergencyStopped: true, verifiedStopped: true });
  });
  for (const [name, place] of Object.entries({ settings, task, chat })) await place.each(page => page.screenshot({ path: info.outputPath(`stopped-${name}-${page.viewportSize()!.width}.png`) }));

  // On a slow line the page hears of the Resume before it can read again why the message waits.
  let goOn!: () => void;
  const slow = new Promise<void>(resolve => { goOn = resolve; });
  for (const page of task.pages) await page.route("**/queued-comments", async route => { await slow; await route.continue(); });
  // Ben resumes on his phone, and now it is Ann who sees it.
  await resumeButton(settings.pages[1]!).click();
  await expect(stopButton(annsSettings)).toBeVisible();
  await settings.each(page => expect(stopButton(page)).toBeVisible());
  for (const place of [task, chat, pausedChat]) await place.each(page => expect(page.getByText(STOPPED)).toHaveCount(0));
  await task.each(async page => {
    await expect(page.getByText("Message saved. Your agent will pick it up.")).toBeVisible();
    await expect(page.getByText(/not active/)).toHaveCount(0);
  });
  goOn();
  await shop.atWork(finch, 1);
  await shop.atWork(wren);

  // Swift stays as Ben has left him, until Ben resumes him.
  await pausedChat.each(page => expect(resumeAgent(page)).toBeVisible());
  expect((await ben.get(`/agents/${swift.id}`)).status).toBe("paused");
  await resumeAgent(pausedChat.pages[1]!).click();
  await expect.poll(async () => (await ben.get(`/agents/${swift.id}`)).status).toBe("idle");
  await pausedChat.each(page => expect(resumeAgent(page)).toHaveCount(0));
  for (const place of [settings, task, chat, pausedChat]) await place.notReloaded();
});

test("when the live connection is silent, the settings still find out, and don't blame somebody who resumes second", async () => {
  const shop = await printShop();
  // The line looks open, and nothing comes through. A line that breaks off would make the page read everything again by itself.
  const offline = (page: Page) => Promise.all([page.clock.install(), page.routeWebSocket(/\/events\/ws/, () => {})]);
  for (const device of ["computer", "phone"] as const) await test.step(device, async () => {
    const page = await ben.open(shop.at("/company/settings"), device, offline);
    await expect(stopButton(page)).toBeVisible();
    await ann.post(`/companies/${shop.id}/emergency-stop`);
    await page.clock.fastForward(30_000);
    await expect(page.getByText(ALL_STOPPED)).toBeVisible();

    await ann.post(`/companies/${shop.id}/emergency-resume`);
    await resumeButton(page).click();
    await expect(page.getByRole("status").filter({ hasText: ALREADY })).toBeVisible();
    await expect(page.getByText(/not paused by Emergency STOP/)).toHaveCount(0);
    await expect(stopButton(page)).toBeVisible();

    await ann.post(`/companies/${shop.id}/emergency-stop`);
    await page.clock.fastForward(30_000);
    await expect(page.getByText(ALL_STOPPED)).toBeVisible();
    await expect(page.getByText(ALREADY)).toHaveCount(0);
    await ann.post(`/companies/${shop.id}/emergency-resume`);
    await page.close();
  });
  await test.step("a refusal for another reason is still told", async () => {
    const page = await ben.open(shop.at("/company/settings"), "phone", offline);
    await ann.post(`/companies/${shop.id}/emergency-stop`);
    await page.clock.fastForward(30_000);
    await expect(resumeButton(page)).toBeVisible();
    await ann.post(`/companies/${shop.id}/archive`);
    await resumeButton(page).click();
    await expect(page.getByRole("alert").filter({ hasText: "Archived companies cannot be resumed" })).toBeVisible();
    await expect(page.getByText(ALREADY)).toHaveCount(0);
  });
});

test("computers that haven't confirmed their stop are counted, and nobody reads that all has stopped", async ({}, info) => {
  const shop = await printShop();
  fs.mkdirSync(info.outputDir, { recursive: true });
  await ann.post("/plugins/install", { packageName: path.resolve(import.meta.dirname, "fixtures/unanswering-sandbox"), isLocalPath: true });
  const settings = await onBoth(shop, "/company/settings");
  const proof = () => ann.get(`/companies/${shop.id}/stop-status`);
  // "Test" in an environment's settings rents a computer for a moment. Its company doesn't say that it has stopped again.
  const rented: Array<{ answers: () => void; tried: Promise<unknown> }> = [];
  for (const name of ["Attic", "Cellar"]) {
    const answersOnce = info.outputPath(name);
    const { id } = await ann.post(`/companies/${shop.id}/environments`, { name: `${name} ${randomUUID().slice(0, 8)}`, driver: "sandbox",
      config: { provider: "unanswering", answersOnce } });
    rented.push({ answers: () => fs.writeFileSync(answersOnce, ""), tried: ann.send("POST", `/environments/${id}/probe?companyId=${shop.id}`) });
    await expect.poll(async () => (await proof()).liveProviderSandboxes, { message: `${name} runs` }).toBe(rented.length);
  }

  const annsSettings = await ann.open(shop.at("/company/settings"));
  await pressStop(annsSettings);
  const seen = async (page: Page, sentence: string) => {
    // The server asks again every 30 seconds.
    await expect(page.getByRole("alert").filter({ hasText: `New work is stopped. ${sentence} You can still resume.` })).toBeVisible({ timeout: 60_000 });
    await expect(page.getByText(ALL_STOPPED)).toHaveCount(0);
    await expect(page.getByText("Verified stopped")).toHaveCount(0);
    await expect(resumeButton(page)).toBeEnabled();
  };
  await seen(annsSettings, "2 computers haven't confirmed they stopped.");
  await settings.each(page => seen(page, "2 computers haven't confirmed they stopped."));
  rented[0]!.answers();
  await settings.each(page => seen(page, "One computer hasn't confirmed it stopped."));
  await settings.each(page => page.screenshot({ path: info.outputPath(`unconfirmed-${page.viewportSize()!.width}.png`) }));

  rented[1]!.answers();
  await settings.each(page => expect(page.getByText(ALL_STOPPED)).toBeVisible({ timeout: 60_000 }));
  expect((await proof()).verifiedStopped).toBe(true);
  for (const { tried } of rented) await tried;
  await settings.notReloaded();
});

test("after Resume the work that STOP has cut goes on by itself, and what a person has stopped doesn't", async ({}, info) => {
  const shop = await printShop();
  const finch = await shop.agent("Finch"), wren = await shop.agent("Wren"), swift = await shop.agent("Swift");
  const [leaflets, poster, badges] = [await shop.task(finch, "Print the leaflets"), await shop.task(wren, "Print the poster"), await shop.task(swift, "Print the badges")];
  for (const agent of [finch, wren, swift]) await shop.atWork(agent);
  const cut = await onBoth(shop, `/issues/${leaflets.identifier}`);
  // This page's own clock will run ahead.
  const ahead = await ben.open(shop.at(`/issues/${poster.identifier}`), "phone", page => page.clock.install());
  const own = await onBoth(shop, `/issues/${badges.identifier}`);

  // Ben stops Swift himself. Then Ann stops everybody.
  await own.pages[0]!.getByRole("button", { name: "Stop", exact: true }).click();
  await expect.poll(() => shop.statuses(swift)).toEqual(["cancelled"]);
  await ann.post(`/companies/${shop.id}/emergency-stop`);
  for (const agent of [finch, wren]) await expect.poll(() => shop.statuses(agent)).toEqual(["cancelled"]);
  await cut.each(page => expect(page.getByText(STOPPED)).toBeVisible());
  await ann.post(`/companies/${shop.id}/emergency-resume`);

  await cut.each(async page => {
    await expect(page.getByText(RESUMING)).toBeVisible();
    await expect(retry(page), "nobody has to press Retry").toHaveCount(0);
  });
  await cut.each(page => page.screenshot({ path: info.outputPath(`resuming-${page.viewportSize()!.width}.png`) }));
  await test.step("the promise ends after two minutes", async () => {
    await expect(ahead.getByText(RESUMING)).toBeVisible();
    await ahead.clock.fastForward(120_000);
    await expect(ahead.getByText(/Press Retry to continue\./)).toBeVisible();
    await expect(ahead.getByText(RESUMING)).toHaveCount(0);
    await expect(retry(ahead)).toBeEnabled();
  });
  await expect.poll(async () => (await shop.runs(finch)).length, { message: "the cut work goes on by itself", timeout: 150_000 }).toBe(2);
  await shop.atWork(finch, 1);
  await cut.each(page => expect(page.getByText(RESUMING)).toHaveCount(0));

  expect(await shop.statuses(swift)).toEqual(["cancelled"]);
  await own.each(async page => {
    await expect(page.getByText(/^Stopped/).first()).toBeVisible();
    await expect(page.getByText(RESUMING)).toHaveCount(0);
  });
  await cut.notReloaded();
});

test("an agent that is still ending when the company resumes can't be resumed a second time", async () => {
  const shop = await printShop();
  const finch = await shop.agent("Finch");
  const file = (name: string) => path.join(gate, name);
  for (const name of ["opening", "release"]) fs.rmSync(file(name), { force: true });
  fs.writeFileSync(file("hold"), "");
  try {
    // His program hangs while it opens the conversation, so it can't end at once.
    const leaflets = await shop.task(finch, "Print the leaflets");
    await expect.poll(() => fs.existsSync(file("opening")), { timeout: 60_000 }).toBe(true);
    const task = await onBoth(shop, `/issues/${leaflets.identifier}`);
    const annsSettings = await ann.open(shop.at("/company/settings"));
    await pressStop(annsSettings);
    await expect(annsSettings.getByRole("alert").filter({ hasText: "Emergency STOP in progress" })).toBeVisible();
    await expect(annsSettings.getByText(ALL_STOPPED)).toHaveCount(0);
    await resumeButton(annsSettings).click();
    await expect(stopButton(annsSettings)).toBeVisible();
    await task.each(async page => {
      await expect(page.getByText(FINISHING)).toBeVisible();
      await expect(resumeAgent(page)).toHaveCount(0);
    });
    fs.rmSync(file("hold"));
    fs.writeFileSync(file("release"), "");
    await task.each(page => expect(page.getByText(FINISHING)).toHaveCount(0));
    await task.each(page => expect(resumeAgent(page)).toHaveCount(0));
    expect((await ben.get(`/agents/${finch.id}`)).status).not.toBe("paused");
  } finally {
    fs.rmSync(file("hold"), { force: true });
    fs.writeFileSync(file("release"), "");
  }
});
