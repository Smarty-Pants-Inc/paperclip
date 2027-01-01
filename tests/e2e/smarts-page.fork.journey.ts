import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser, type BrowserContext, type Page } from "@playwright/test";

// Ours. The Smarts page: find a document, open it at its own address, make one in a project or for everybody, pin it.
// Who may see one is the rule of the project it is in. Real sign-in needs its own server: the shared one trusts every
// caller as the same person.
test.setTimeout(420_000);

const PHONE = { width: 390, height: 844 };

async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "smarts-page-"));
  const config = path.join(home, "config.json");
  const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    stdio: "ignore",
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
      // Four people sign up within seconds.
      PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
    },
  });
  const exited = once(server, "exit");
  return { origin, config, server, async stop() {
    server.kill("SIGTERM");
    await Promise.race([exited, new Promise<void>(resolve => setTimeout(resolve, 5000))]);
    if (server.exitCode === null) server.kill("SIGKILL");
    await exited;
  } };
}

test("people find, open, make and pin Smarts, and nobody sees one of a project they may not open", async ({ browser }, testInfo) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const contexts: BrowserContext[] = [];
  const send = async (request: APIRequestContext, method: "POST" | "PATCH" | "PUT" | "DELETE", route: string, data?: object) => {
    const response = await request.fetch(`${origin}/api/${route}`, { method, headers: { Origin: origin }, data });
    expect(response.ok(), `${method} ${route}: ${response.status()} ${await response.text()}`).toBe(true);
    return response.status() === 204 ? null : response.json();
  };
  const read = async (request: APIRequestContext, route: string) => {
    const response = await request.get(`${origin}/api/${route}`);
    return { status: response.status(), text: await response.text() };
  };
  const json = async (request: APIRequestContext, route: string) => {
    const answer = await read(request, route);
    expect(answer.status, `GET ${route}: ${answer.text}`).toBe(200);
    return JSON.parse(answer.text);
  };
  const open = async (b: Browser, options: Parameters<Browser["newContext"]>[0] = {}) => {
    const context = await b.newContext({ serviceWorkers: "block", ...options });
    contexts.push(context);
    return context;
  };
  const accept = (request: APIRequestContext, url: string) =>
    send(request, "POST", `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  // The words of a living Smart, in the editor. A change of its title stays with the editor for now.
  const line = (page: Page) => page.locator(".smarts .live affine-paragraph rich-text").first();
  const opened = async (page: Page) => {
    await expect(page.locator(".smarts[data-ready]")).toBeVisible({ timeout: 45_000 });
    await expect(line(page)).toBeVisible();
  };
  const database = async () => {
    const { connectionString } = JSON.parse(await readFile(config, "utf8")).database;
    return createRequire(path.resolve("packages/db/package.json"))("postgres")(connectionString, { max: 1 });
  };
  const shot = (page: Page, name: string) => page.screenshot({ path: testInfo.outputPath(`${name}.png`) });

  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 120_000 }).toBe("authenticated");

    const signUp = async (name: string, options: Parameters<Browser["newContext"]>[0] = {}) => {
      const context = await open(browser, options);
      const login = { email: `${randomUUID()}@example.invalid`, password: randomUUID() };
      const { user } = await send(context.request, "POST", "auth/sign-up/email", { name, ...login });
      return { context, request: context.request, userId: user.id as string, login };
    };
    const owner = await signUp("Company owner");
    const bootstrap = execFileSync("pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    await accept(owner.request, bootstrap);
    const company = await send(owner.request, "POST", "companies", { name: "Garden club" });
    const scope = `companies/${company.id}`;
    const board = `${origin}/${company.issuePrefix}`;
    const member = async (name: string, options: Parameters<Browser["newContext"]>[0] = {}) => {
      const person = await signUp(name, options);
      const invite = await send(owner.request, "POST", `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
      await accept(person.request, invite.inviteUrl);
      return person;
    };
    const ann = await member("Ann");
    const ben = await member("Ben", { viewport: PHONE, hasTouch: true, isMobile: true });
    const cat = await member("Cat");

    const project = await send(owner.request, "POST", `${scope}/projects`, { name: "Greenhouse", status: "in_progress", visibility: "private" });
    const join = (userId: string) => send(owner.request, "POST", `projects/${project.id}/access-members`, { subjectType: "user", subjectId: userId });
    const annIn = await join(ann.userId);
    const benIn = await join(ben.userId);
    const smartsOf = (person: { request: APIRequestContext }, query = "") => json(person.request, `${scope}/smarts${query}`);
    const idsOf = async (person: { request: APIRequestContext }, query = "") =>
      ((await smartsOf(person, query)).smarts as { id: string }[]).map(smart => smart.id);

    await test.step("with the switch off, the address says so and the server gives nothing", async () => {
      expect((await read(ann.request, `${scope}/smarts`)).status).toBe(404);
      const page = await ann.context.newPage();
      await page.goto(`${board}/smarts`);
      await expect(page.getByText("Smarts are off", { exact: true })).toBeVisible({ timeout: 30_000 });
      await page.close();
    });
    await send(owner.request, "PATCH", "instance/settings/experimental", { enableSmarts: true });
    // The editor's own process starts with the switch.
    await expect.poll(async () => (await json(owner.request, "health")).smarts, { timeout: 45_000 }).toBe("ready");

    const annPage = await ann.context.newPage();
    await test.step("with nothing there yet, the page says so and offers New", async () => {
      await annPage.goto(`${board}/smarts`);
      await expect(annPage.getByText("No Smarts yet.", { exact: true })).toBeVisible({ timeout: 30_000 });
      await expect(annPage.getByRole("button", { name: "New Smart", exact: true })).toBeVisible();
    });

    // A document of an ordinary task that no agent has touched. Artifacts leaves it out; Smarts must not.
    const task = await send(ann.request, "POST", `${scope}/issues`, { title: "Order the seeds", status: "backlog" });
    const note = await send(ann.request, "PUT", `issues/${task.id}/documents/seed-list`, { title: "Seed list", format: "markdown", body: "Tomatoes and basil" });

    // An ordinary task in the project, to compare the quiet one with.
    const ordinary = await send(ann.request, "POST", `${scope}/issues`, { title: "Clean the panes", status: "backlog", projectId: project.id });

    const smartId = await test.step("Ann makes one in the project and lands on its address", async () => {
      await annPage.goto(`${board}/smarts`);
      await expect(annPage.getByRole("link", { name: /Seed list/ })).toBeVisible({ timeout: 30_000 });
      await annPage.getByRole("button", { name: "New", exact: true }).click();
      const dialog = annPage.getByRole("dialog", { name: "New Smart" });
      await expect(dialog.getByText("Everybody in the organization can open it.")).toBeVisible();
      await dialog.getByLabel("Name").fill("Watering plan");
      await dialog.getByLabel("Project").selectOption({ label: "Greenhouse" });
      await expect(dialog.getByText("Only people who may open this project can open it.")).toBeVisible();
      await shot(annPage, "new");
      await dialog.getByRole("button", { name: "Create" }).click();
      await expect(annPage).toHaveURL(new RegExp(`${board}/smarts/[0-9a-f-]{36}$`));
      await opened(annPage);
      return new URL(annPage.url()).pathname.split("/").at(-1)!;
    });
    await test.step("she writes in it at once, and the words are there after a reload", async () => {
      await line(annPage).click();
      await annPage.keyboard.type("Water the tomatoes twice a day", { delay: 15 });
      await expect(annPage.getByTestId("smart-save")).toHaveAttribute("data-state", "saved", { timeout: 20_000 });
      await annPage.reload();
      await opened(annPage);
      await expect(line(annPage)).toContainText("Water the tomatoes twice a day");
      await expect(annPage.getByRole("link", { name: "Smarts", exact: true }).first()).toBeVisible();
      await shot(annPage, "written");
      // One button to the whole screen and back: the same address, the same words.
      await annPage.getByRole("button", { name: "Full screen" }).click();
      await expect(annPage).toHaveURL(`${board}/smarts/${smartId}?smart=${smartId}`);
      await expect(annPage.getByRole("dialog", { name: "Document" })).toBeVisible();
      await expect(annPage.locator(".smarts")).toHaveCount(1);
      await annPage.keyboard.press("Escape");
      await expect(annPage).toHaveURL(`${board}/smarts/${smartId}`);
      await expect(line(annPage)).toContainText("Water the tomatoes twice a day");
    });
    const smart = await json(ann.request, `${scope}/smarts/${smartId}`);
    expect(smart).toMatchObject({ title: "Watering plan", living: true, task: null, project: { id: project.id, name: "Greenhouse" } });

    await test.step("its home is one quiet task that shows nowhere among the tasks", async () => {
      const second = await send(ann.request, "POST", `${scope}/smarts`, { title: "Shade cloth", projectId: project.id });
      expect(second.issueId).toBe(smart.issueId);
      const home = await json(ann.request, `issues/${smart.issueId}`);
      expect(home).toMatchObject({ projectId: project.id, assigneeAgentId: null, assigneeUserId: null, createdByUserId: null });
      for (const list of [`${scope}/issues`, `${scope}/issues?projectId=${project.id}`, `${scope}/issues?q=Smarts`, `${scope}/search?q=Smarts`]) {
        const answer = await read(ann.request, list);
        expect(answer.status, list).toBe(200);
        expect(answer.text, list).not.toContain(smart.issueId);
      }
      const projects = await json(ann.request, `${scope}/projects`) as { id: string; taskCount?: number }[];
      expect(projects.find(item => item.id === project.id), "only the ordinary task counts").toMatchObject({ taskCount: 1 });
      await send(owner.request, "PATCH", "instance/settings/experimental", { enableResponsibilities: true });
      const loose = await read(ann.request, `${scope}/responsibilities`);
      expect(loose.status, loose.text).toBe(200);
      expect(loose.text, "ordinary work is there").toContain(ordinary.id);
      expect(loose.text, "the quiet task isn't").not.toContain(smart.issueId);
      // The organization has none yet. Three people press New at the same moment: one quiet task, not three.
      const first = await Promise.all([ann, ben, cat].map((person, index) =>
        send(person.request, "POST", `${scope}/smarts`, { title: `Tool list ${index}` })));
      expect(new Set(first.map(item => item.issueId)).size).toBe(1);
      const quiet = first[0]!;
      // A task that somebody calls "Smarts" is a new one, never the quiet task.
      const sameName = await send(ann.request, "POST", `${scope}/issues`, { title: "Smarts", status: "backlog" });
      expect(sameName.id).not.toBe(quiet.issueId);
      for (const item of first) await send(ann.request, "DELETE", `issues/${item.issueId}/documents/${item.documentKey}`);
      await send(ann.request, "DELETE", `issues/${sameName.id}`);
      await annPage.goto(`${board}/issues`);
      await expect(annPage.getByText("Order the seeds").first()).toBeVisible({ timeout: 30_000 });
      await expect(annPage.getByRole("main").getByText("Smarts", { exact: true })).toHaveCount(0);
    });

    await test.step("Ben finds it on his phone, opens it, and back leads to the page", async () => {
      const page = await ben.context.newPage();
      await page.goto(`${board}/smarts`);
      await page.getByLabel("Search Smarts").fill("watering");
      await expect(page.getByRole("region", { name: "Found" }).getByRole("link")).toHaveCount(1);
      await shot(page, "phone-found");
      await page.getByRole("link", { name: /Watering plan/ }).click();
      await expect(page).toHaveURL(`${board}/smarts/${smartId}`);
      await opened(page);
      await expect(line(page)).toContainText("Water the tomatoes twice a day");
      await shot(page, "phone-open");
      await page.getByRole("button", { name: "Back", exact: true }).tap();
      await expect(page).toHaveURL(`${board}/smarts?q=watering`);
      await expect(page.getByRole("link", { name: /Watering plan/ })).toBeVisible();
      await expect(page.locator(".smarts")).toHaveCount(0);
      // A link to the whole screen, as somebody at a computer copies it: one tap on Back leads out of it, too.
      await page.goto("about:blank");
      const shared = await ben.context.newPage();
      await shared.goto(`${board}/smarts/${smartId}?smart=${smartId}`);
      await opened(shared);
      await shared.getByRole("button", { name: "Back", exact: true }).tap();
      await expect(shared).toHaveURL(`${board}/smarts`);
      await expect(shared.locator(".smarts")).toHaveCount(0);
      await shared.close();
      await page.close();
    });

    await test.step("what is written in it can be found, and so can a document that has no title", async () => {
      // Its text is ready for reading once everybody has left it.
      await annPage.goto(`${board}/smarts`);
      await expect.poll(() => idsOf(ann, "?q=twice%20a%20day"), { timeout: 60_000 }).toEqual([smartId]);
      const bulbs = await send(ann.request, "PUT", `issues/${task.id}/documents/spring-bulbs`, { format: "markdown", body: "Forty tulips" });
      await annPage.getByLabel("Search Smarts").fill("spring bulbs");
      await expect(annPage.getByRole("region", { name: "Found" }).getByRole("link", { name: /Spring bulbs/ })).toHaveCount(1);
      expect(await idsOf(ann, "?q=spring%20bulbs")).toEqual([bulbs.id]);
      await send(ann.request, "DELETE", `issues/${task.id}/documents/spring-bulbs`);
    });

    await test.step("whoever closes New while it is still at work stays where they are", async () => {
      let go = () => {};
      const held = new Promise<void>(resolve => { go = resolve; });
      await annPage.route(`**/api/${scope}/smarts`, async route => {
        if (route.request().method() === "POST") await held;
        await route.continue();
      });
      await annPage.goto(`${board}/smarts`);
      await annPage.getByRole("button", { name: "New", exact: true }).click();
      const dialog = annPage.getByRole("dialog", { name: "New Smart" });
      await dialog.getByLabel("Name").fill("Compost");
      await dialog.getByRole("button", { name: "Create" }).click();
      await dialog.getByRole("button", { name: "Cancel" }).click();
      await annPage.getByRole("button", { name: "New", exact: true }).click();
      await dialog.getByLabel("Name").fill("Half a name");
      go();
      await expect(annPage.getByRole("link", { name: /Compost/, includeHidden: true })).toHaveCount(1, { timeout: 15_000 });
      await expect(dialog.getByLabel("Name")).toHaveValue("Half a name");
      await expect(annPage).toHaveURL(`${board}/smarts`);
      await dialog.getByRole("button", { name: "Cancel" }).click();
      await annPage.unroute(`**/api/${scope}/smarts`);
      const [compost] = await idsOf(ann, "?q=compost");
      const made = await json(ann.request, `${scope}/smarts/${compost}`);
      await send(ann.request, "DELETE", `issues/${made.issueId}/documents/${made.documentKey}`);
    });

    const pinKey = `document:${company.id}:${smartId}`;
    const pinnedOf = async (page: Page) => page.getByRole("region", { name: "Pinned" });
    const annSecond = await open(browser);
    await send(annSecond.request, "POST", "auth/sign-in/email", ann.login);
    await test.step("Ann pins it in one browser and sees the pin in another", async () => {
      await annPage.goto(`${board}/smarts`);
      await annPage.getByRole("button", { name: "Pin Watering plan" }).click();
      await expect((await pinnedOf(annPage)).getByRole("link", { name: /Watering plan/ })).toBeVisible();
      await expect(annPage.getByRole("region", { name: "Newest" }).getByRole("link", { name: /Watering plan/ })).toHaveCount(0);
      await shot(annPage, "pinned");
      await expect.poll(async () => (await json(ann.request, `${scope}/sidebar-preferences/me`)).pinnedNavigation).toContain(pinKey);
      const other = await annSecond.newPage();
      await other.goto(`${board}/smarts`);
      await expect((await pinnedOf(other)).getByRole("link", { name: /Watering plan/ })).toBeVisible({ timeout: 30_000 });

      // A task's document opens as it does in its task. Its title changes: the address stays, and the open page and the pin follow.
      await other.getByRole("button", { name: "Pin Seed list" }).click();
      const now = await json(ann.request, `issues/${task.id}/documents/seed-list`);
      await send(ann.request, "PUT", `issues/${task.id}/documents/seed-list`, {
        title: "Seed list, summer", format: "markdown", body: "Tomatoes, basil and beans", baseRevisionId: now.latestRevisionId });
      await expect((await pinnedOf(other)).getByRole("link", { name: /Seed list, summer/ })).toBeVisible({ timeout: 15_000 });
      await other.goto(`${board}/smarts/${note.id}`);
      await expect(other.getByRole("heading", { name: "Seed list, summer" })).toBeVisible();
      await expect(other.getByText("Tomatoes, basil and beans")).toBeVisible();
      await expect(other.locator(".smarts")).toHaveCount(0);
      await shot(other, "open");
      await other.close();
      await annPage.goto(`${board}/smarts`);
      await annPage.getByRole("button", { name: "Unpin Seed list, summer" }).click();
      await expect((await pinnedOf(annPage)).getByRole("link")).toHaveCount(1);
      await expect(annPage.getByRole("region", { name: "Newest" }).getByRole("link", { name: /Seed list, summer/ })).toBeVisible();
      // The project gets another name: the open page follows.
      await send(owner.request, "PATCH", `projects/${project.id}`, { name: "Glasshouse" });
      await expect((await pinnedOf(annPage)).getByText("Glasshouse")).toBeVisible({ timeout: 15_000 });
      await send(owner.request, "PATCH", `projects/${project.id}`, { name: "Greenhouse" });
    });

    await test.step("Cat, who may not open the project, finds it nowhere", async () => {
      expect(await idsOf(cat)).toEqual([note.id]);
      expect(await idsOf(cat, "?q=watering")).toEqual([]);
      expect(await idsOf(cat, `?ids=${smartId}`)).toEqual([]);
      const direct = await read(cat.request, `${scope}/smarts/${smartId}`);
      expect(direct.status).toBe(404);
      expect(direct.text).not.toContain("Watering");
      const refused = await cat.request.post(`${origin}/api/${scope}/smarts`, { headers: { Origin: origin }, data: { title: "Mine", projectId: project.id } });
      expect(refused.status()).toBe(404);
      // Even a pin that names it draws nothing.
      const before = (await json(cat.request, `${scope}/sidebar-preferences/me`)).pinnedNavigation ?? null;
      await send(cat.request, "PUT", `${scope}/sidebar-preferences/me`, {
        expectedUserId: cat.userId, expectedPinnedNavigation: before, pinnedNavigation: [...(before ?? []), pinKey] });
      const page = await cat.context.newPage();
      await page.goto(`${board}/smarts`);
      await expect(page.getByRole("link", { name: /Seed list/ })).toBeVisible({ timeout: 30_000 });
      await expect(page.getByText(/Watering/)).toHaveCount(0);
      await expect(await pinnedOf(page)).toHaveCount(0);
      await page.goto(`${board}/smarts/${smartId}`);
      await expect(page.getByText("This Smart isn’t here", { exact: true })).toBeVisible();
      await expect(page.locator(".smarts")).toHaveCount(0);
      // The editor's own address refuses her too, also beside another page.
      const live = await read(cat.request, `smarts/${smartId}`);
      expect(live.status).toBe(404);
      expect(live.text).not.toContain("Watering");
      await shot(page, "not-here");
      await page.close();
    });

    await test.step("one for the whole organization is there for everybody", async () => {
      const [made, twin] = await Promise.all([ann, cat].map((person, index) =>
        send(person.request, "POST", `${scope}/smarts`, { title: ["House rules", "Opening hours"][index] })));
      expect(made).toMatchObject({ task: null, project: null });
      expect(twin.issueId).toBe(made.issueId);
      expect((await idsOf(cat)).sort()).toEqual([made.id, twin.id, note.id].sort());
      expect(await idsOf(cat, "?q=smarts")).toEqual([]);
      // Page by page, every one comes once, newest first.
      const seen: string[] = [];
      for (let cursor: string | null = ""; cursor !== null;) {
        const answer = await smartsOf(ann, `?limit=1${cursor && `&cursor=${encodeURIComponent(cursor)}`}`);
        seen.push(...answer.smarts.map((item: { id: string }) => item.id));
        cursor = answer.nextCursor;
      }
      expect(seen).toEqual(await idsOf(ann));
      expect(new Set(seen).size).toBe(5);
    });

    await test.step("two people who press New in a new project at the same moment get one quiet task", async () => {
      const orchard = await send(owner.request, "POST", `${scope}/projects`, { name: "Orchard", status: "in_progress" });
      const made = await Promise.all([ann, ben, cat].map((person, index) => send(person.request, "POST", `${scope}/smarts`,
        { title: `Apple ${index}`, projectId: index ? orchard.id : orchard.id.toUpperCase() })));
      expect(new Set(made.map(item => item.issueId)).size).toBe(1);
      for (const item of made) await send(ann.request, "DELETE", `issues/${item.issueId}/documents/${item.documentKey}`);
      await send(owner.request, "DELETE", `projects/${orchard.id}`);
    });

    await test.step("the first New in a project and an ordinary task there at the same moment: both are made", async () => {
      for (let round = 0; round < 6; round += 1) {
        const shed = await send(owner.request, "POST", `${scope}/projects`, { name: `Shed ${round}`, status: "in_progress" });
        const [made, ...tasks] = await Promise.all([
          send(ann.request, "POST", `${scope}/smarts`, { title: `Shelf ${round}`, projectId: shed.id }),
          ...[ben, cat, owner].map((person, index) => send(person.request, "POST", `${scope}/issues`, { title: `Sweep ${round} ${index}`, status: "backlog", projectId: shed.id })),
        ]);
        await send(ann.request, "DELETE", `issues/${made.issueId}/documents/${made.documentKey}`);
        for (const item of tasks) await send(owner.request, "DELETE", `issues/${item.id}`);
      }
    });

    await test.step("New and the end of a project at the same moment: the Smart is there with its project, or neither is", async () => {
      const outcomes = new Set<string>();
      const sql = await database();
      for (let round = 0; round < 12; round += 1) {
        const bed = await send(owner.request, "POST", `${scope}/projects`, { name: `Bed ${round}`, status: "in_progress" });
        const making = () => ann.request.post(`${origin}/api/${scope}/smarts`, { headers: { Origin: origin }, data: { title: `Row ${round}`, projectId: bed.id } });
        const ending = () => owner.request.delete(`${origin}/api/projects/${bed.id}`, { headers: { Origin: origin } });
        const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
        const [made, ended] = await Promise.all([making(), wait(round * 6).then(ending)]);
        outcomes.add(`${made.status()} ${ended.status()}`);
        expect([[201, 409], [404, 200]], `New ${made.status()}, end ${ended.status()}`).toContainEqual([made.status(), ended.status()]);
        if (made.status() !== 201) {
          // Nothing is left behind either, where nobody could see it.
          expect(await sql`select id from documents where title = ${`Row ${round}`}`).toHaveLength(0);
          expect(await sql`select id from issues where project_id = ${bed.id}`).toHaveLength(0);
          continue;
        }
        const item = await made.json();
        expect(await idsOf(ann, `?ids=${item.id}`)).toEqual([item.id]);
        await send(ann.request, "DELETE", `issues/${item.issueId}/documents/${item.documentKey}`);
        await send(owner.request, "DELETE", `projects/${bed.id}`);
      }
      await sql.end();
      testInfo.annotations.push({ type: "New and end", description: [...outcomes].join(", ") });
    });

    await test.step("with more than a hundred pins, and many documents of the same moment, each is there once", async () => {
      const many = await send(cat.request, "POST", `${scope}/issues`, { title: "A hundred beds", status: "backlog" });
      const ids: string[] = [];
      for (let index = 0; index < 130; index += 1) {
        ids.push((await send(cat.request, "PUT", `issues/${many.id}/documents/bed-${index}`, { title: `Bed no. ${index}`, format: "markdown", body: "Peat" })).id);
      }
      // All in the same moment, or a thousandth of a thousandth of a second apart: that is where a page would lose one.
      const sql = await database();
      await sql`update documents set updated_at = timestamptz '2026-01-01 00:00:00.000001+00' + (case when id = any(${ids.slice(0, 60)}::uuid[]) then interval '0' else interval '1 microsecond' end)
        where id = any(${ids}::uuid[])`;
      await sql.end();
      const seen: string[] = [];
      for (let cursor: string | null = ""; cursor !== null;) {
        const answer = await smartsOf(cat, `?q=bed%20no&limit=7${cursor && `&cursor=${encodeURIComponent(cursor)}`}`);
        seen.push(...answer.smarts.map((item: { id: string }) => item.id));
        cursor = answer.nextCursor;
      }
      const [late, early] = [ids.slice(60), ids.slice(0, 60)].map(half => [...half].sort().reverse());
      expect(seen).toEqual([...late!, ...early!]);

      const before = (await json(cat.request, `${scope}/sidebar-preferences/me`)).pinnedNavigation ?? null;
      const pins = ids.slice(0, 103).map(id => `document:${company.id}:${id}`);
      await send(cat.request, "PUT", `${scope}/sidebar-preferences/me`, { expectedUserId: cat.userId, expectedPinnedNavigation: before, pinnedNavigation: pins });
      const page = await cat.context.newPage();
      await page.goto(`${board}/smarts?q=bed+no`);
      await expect((await pinnedOf(page)).getByRole("link")).toHaveCount(103, { timeout: 30_000 });
      await expect((await pinnedOf(page)).getByRole("link", { name: "Bed no. 102" })).toHaveCount(1);
      const more = page.getByRole("button", { name: "Show more" });
      while (await more.count()) { await more.click(); await expect(page.getByRole("button", { name: "Loading…" })).toHaveCount(0); }
      await expect(page.getByRole("region", { name: "Found" }).getByRole("link")).toHaveCount(27);
      await page.close();
      await send(cat.request, "DELETE", `issues/${many.id}`);
    });

    await test.step("whoever loses it while it is open sees it go, without a reload", async () => {
      const page = await annSecond.newPage();
      await page.goto(`${board}/smarts/${smartId}`);
      await opened(page);
      await send(owner.request, "DELETE", `projects/${project.id}/access-members/${annIn.id}`);
      await expect(page.getByText("This Smart isn’t here", { exact: true })).toBeVisible({ timeout: 20_000 });
      await expect(page.locator(".smarts")).toHaveCount(0);
      await expect(page.getByText(/Water/)).toHaveCount(0);
      await page.getByRole("link", { name: "All Smarts" }).click();
      await expect(page.getByRole("link", { name: /House rules/ })).toBeVisible();
      await expect(page.getByText(/Watering/)).toHaveCount(0);
      await page.close();
      annIn.id = (await join(ann.userId)).id;
    });

    await test.step("whoever loses it with only the list open sees the titles go, without a reload", async () => {
      const list = await annSecond.newPage();
      const found = await annSecond.newPage();
      await list.goto(`${board}/smarts`);
      await found.goto(`${board}/smarts?q=tomatoes`);
      for (const page of [list, found]) await expect(page.getByText(/Watering/).first()).toBeVisible({ timeout: 30_000 });
      await expect((await pinnedOf(list)).getByText(/Watering/)).toBeVisible();
      await send(owner.request, "DELETE", `projects/${project.id}/access-members/${annIn.id}`);
      for (const page of [list, found]) await expect(page.getByText(/Watering/)).toHaveCount(0, { timeout: 20_000 });
      // A page that is still loading shows no title either: count again once each has its answer.
      await expect(list.getByRole("link", { name: /House rules/ })).toBeVisible();
      await expect(found.getByRole("link", { name: /Seed list/ })).toBeVisible();
      for (const page of [list, found]) await expect(page.getByText(/Watering|Shade cloth/)).toHaveCount(0);
      await found.close();
      annIn.id = (await join(ann.userId)).id;
      // The same when an open project is made private: the signal names no project.
      const shared = await send(owner.request, "POST", `${scope}/projects`, { name: "Compost", status: "in_progress" });
      const heap = await send(owner.request, "POST", `${scope}/smarts`, { title: "Heap rota", projectId: shared.id });
      const page = await cat.context.newPage();
      const told: string[] = [];
      page.on("websocket", socket => socket.on("framereceived", frame => { told.push(String(frame.payload)); }));
      await page.goto(`${board}/smarts`);
      await expect(page.getByText("Heap rota")).toBeVisible({ timeout: 30_000 });
      told.length = 0;
      await send(owner.request, "PATCH", `projects/${shared.id}`, { visibility: "private" });
      await expect(page.getByText("Heap rota")).toHaveCount(0, { timeout: 20_000 });
      await expect(page.getByRole("link", { name: /House rules/ })).toBeVisible();
      await expect(page.getByText("Heap rota")).toHaveCount(0);
      expect(told.join("\n")).toContain("project.access_ended");
      expect(told.join("\n")).not.toContain(shared.id);
      await page.close();
      await list.close();
      await send(owner.request, "DELETE", `issues/${heap.issueId}/documents/${heap.documentKey}`);
    });

    await test.step("a name changed while the page is still loading is there without a reload", async () => {
      const shared = await send(owner.request, "POST", `${scope}/projects`, { name: "Compost", status: "in_progress" });
      const bins = await send(owner.request, "POST", `${scope}/smarts`, { title: "Bin rota", projectId: shared.id });
      const page = await cat.context.newPage();
      let connect!: () => void;
      const mayConnect = new Promise<void>(resolve => { connect = resolve; });
      let answer!: () => void;
      const mayAnswer = new Promise<void>(resolve => { answer = resolve; });
      // The list is read before the live connection is there, and its answer arrives after it.
      await page.routeWebSocket("**/api/companies/*/events/ws", async socket => {
        await mayConnect;
        socket.connectToServer().onMessage(message => { socket.send(message); answer(); });
      });
      let asked!: () => void;
      const firstAsked = new Promise<void>(resolve => { asked = resolve; });
      await page.route("**/api/companies/*/smarts", async route => {
        const response = await route.fetch();
        asked();
        await mayAnswer;
        await route.fulfill({ response });
      });
      await page.goto(`${board}/smarts`);
      await firstAsked;
      await send(owner.request, "PATCH", `projects/${shared.id}`, { name: "Leaf mould" });
      connect();
      // Something the live connection brings, so that it is known to be open.
      await expect.poll(async () => {
        await send(owner.request, "PATCH", `issues/${task.id}`, { priority: "high" });
        return Promise.race([mayAnswer.then(() => true), new Promise<boolean>(resolve => setTimeout(resolve, 200, false))]);
      }, { timeout: 30_000 }).toBe(true);
      await expect(page.getByRole("link", { name: /Bin rota.*Leaf mould/ })).toBeVisible({ timeout: 20_000 });
      await page.close();
      await send(owner.request, "DELETE", `issues/${bins.issueId}/documents/${bins.documentKey}`);
    });

    await test.step("whoever leaves the project loses its Smarts, also the person who made the first one", async () => {
      for (const [person, membership] of [[ben, benIn], [ann, annIn]] as const) {
        expect(await idsOf(person, `?ids=${smartId}`)).toEqual([smartId]);
        await send(owner.request, "DELETE", `projects/${project.id}/access-members/${membership.id}`);
        expect(await idsOf(person, `?ids=${smartId}`)).toEqual([]);
        expect((await read(person.request, `${scope}/smarts/${smartId}`)).status).toBe(404);
        expect((await read(person.request, `issues/${smart.issueId}`)).status).toBe(404);
      }
      await annPage.goto(`${board}/smarts`);
      await expect(annPage.getByRole("link", { name: /House rules/ })).toBeVisible({ timeout: 30_000 });
      await expect(annPage.getByText(/Watering/)).toHaveCount(0);
    });

    await test.step("a project isn't deleted while it holds Smarts, and says why", async () => {
      const remove = () => owner.request.delete(`${origin}/api/projects/${project.id}`, { headers: { Origin: origin } });
      await send(owner.request, "DELETE", `issues/${ordinary.id}`);
      const refused = await remove();
      expect(refused.status()).toBe(409);
      expect(await refused.text()).toContain("This project still has Smarts");
      for (const item of (await smartsOf(owner)).smarts.filter((one: { project: unknown }) => one.project)) {
        await send(owner.request, "DELETE", `issues/${item.issueId}/documents/${item.documentKey}`);
      }
      expect((await remove()).ok()).toBe(true);
    });

    await test.step("switched off while the page is open, it says so at the next step", async () => {
      await send(owner.request, "PATCH", "instance/settings/experimental", { enableSmarts: false });
      await annPage.getByLabel("Search Smarts").fill("rules");
      await expect(annPage.getByText("Smarts are off", { exact: true })).toBeVisible({ timeout: 15_000 });
    });
  } finally {
    for (const context of contexts) await context.close().catch(() => {});
    await stop();
  }
});
