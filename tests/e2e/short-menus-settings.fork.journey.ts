import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { copyFileSync, cpSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import {
  expect, test, type APIRequestContext, type Browser, type BrowserContext, type BrowserContextOptions, type Page, type PlaywrightWorkerArgs,
} from "@playwright/test";
import { claimServer, firstPerson, restartableApp } from "./short-menus-server";

// The short Settings and its "Server" door, for the person who runs the server, an owner
// who does not, and an ordinary member, on computer and phone. Real server, database and
// sign-in. Every person signs up once and keeps that session, because sign-in is rate limited.

const COMPUTER: BrowserContextOptions = { viewport: { width: 1440, height: 960 } };
const PHONE: BrowserContextOptions = { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true };
const ROWS = ["You", "Org", "People", "Keys", "Connections", "Activity and costs"];
const SERVER_ROWS_ADMIN = [
  "General", "Skills", "Environments", "Access", "Experimental", "System plugins", "Adapters",
  "Models and checks", "Outside vaults", "Export", "Import",
];
const SERVER_ROWS_OWNER = ["General", "Skills", "Models and checks", "Outside vaults", "Export", "Import"];

type Who = "admin" | "owner" | "member";
interface Person {
  email: string;
  password: string;
  request: APIRequestContext;
}
const people = {} as Record<Who, Person>;

async function openSession(playwright: PlaywrightWorkerArgs["playwright"], origin: string) {
  return playwright.request.newContext({ baseURL: origin, extraHTTPHeaders: { Origin: origin } });
}

async function call(request: APIRequestContext, route: string, method = "GET", data?: object) {
  const response = await request.fetch(`/api/${route}`, { method, data });
  const label = route.startsWith("invites/") ? "accept invitation" : route;
  expect(response.ok(), `${method} ${label}: ${response.status()}`).toBe(true);
  return response.json();
}

async function refusal(request: APIRequestContext, route: string, method = "GET", data?: object) {
  return (await request.fetch(`/api/${route}`, { method, data })).status();
}

test.beforeAll(async ({ playwright, baseURL }) => {
  const admin = await openSession(playwright, baseURL!);
  await claimServer(admin, baseURL!);
  people.admin = { email: firstPerson.email, password: firstPerson.password, request: admin };
  await call(admin, "instance/settings/experimental", "PATCH", { enableAgentChat: true, enableClassicTaskInterface: false });
  for (const [who, name] of [["owner", "Olga Owner"], ["member", "Max Member"]] as const) {
    const request = await openSession(playwright, baseURL!);
    const person = { email: `${randomUUID()}@example.test`, password: randomUUID() };
    await call(request, "auth/sign-up/email", "POST", { ...person, name });
    people[who] = { ...person, request };
  }
});

test.afterAll(async () => {
  await Promise.all(Object.values(people).map((person) => person.request.dispose()));
});

interface Visitors {
  // The same person can own one organization and be an admin in another.
  role?: "owner" | "admin";
  member?: boolean;
  agent?: { agentName: string; capabilities: string };
}
const helper = { agentName: "Helper Hana", capabilities: "Answers questions" };

// Only invite the people the journey needs. Real invite links are rate limited.
async function company(
  playwright: PlaywrightWorkerArgs["playwright"],
  origin: string,
  visitors: Visitors = { role: "owner", member: true, agent: helper },
) {
  const admin = people.admin.request;
  const created = await call(admin, "companies", "POST", { name: `Settings studio ${randomUUID()}` });
  for (const [who, humanRole] of [["owner", visitors.role], ["member", visitors.member && "operator"]] as const) {
    if (!humanRole) continue;
    const invite = await call(admin, `companies/${created.id}/invites`, "POST", { allowedJoinTypes: "human", humanRole });
    const accepted = await call(people[who].request, `invites/${invite.token}/accept`, "POST", { requestType: "human" });
    expect(accepted.status, `${who} joins`).toBe("approved");
  }
  if (visitors.agent) {
    const invite = await call(admin, `companies/${created.id}/invites`, "POST", { allowedJoinTypes: "agent" });
    const outside = await openSession(playwright, origin);
    try {
      await call(outside, `invites/${invite.token}/accept`, "POST", {
        requestType: "agent", adapterType: "claude_local", ...visitors.agent,
      });
    } finally {
      await outside.dispose();
    }
  }
  return { id: created.id as string, prefix: created.issuePrefix as string };
}

// Each person gets a browser of their own, filmed. They are closed after the test, also
// after a failed one, which is when the film is saved.
const opened: BrowserContext[] = [];
async function visit(browser: Browser, who: Who, size: BrowserContextOptions) {
  const context = await browser.newContext({
    ...size,
    storageState: await people[who].request.storageState(),
    recordVideo: { dir: test.info().outputPath("film"), size: size.viewport! },
  });
  opened.push(context);
  return context.newPage();
}
test.afterEach(async () => {
  await Promise.all(opened.splice(0).map((context) => context.close()));
});

let pictures = 0;
async function picture(page: Page, name: string) {
  pictures += 1;
  // A page whose person has not chosen a theme follows the device, so one step gives both.
  for (const colorScheme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme });
    await expect(page.locator("html")).toHaveClass(colorScheme === "dark" ? /dark/ : /^(?!.*dark)/);
    await page.screenshot({ path: test.info().outputPath(`${String(pictures).padStart(2, "0")}-${name}-${colorScheme}.png`), animations: "disabled" });
  }
  await page.emulateMedia({ colorScheme: "light" });
}

const at = (page: Page) => new URL(page.url()).pathname + new URL(page.url()).search;
const main = (page: Page) => page.locator("#main-content");
const title = (page: Page, name: string) => main(page).getByRole("heading", { name, exact: true, level: 1 });
const sideList = (page: Page) => page.getByRole("navigation", { name: "Settings" });
const phoneList = (page: Page) => page.getByRole("list", { name: "Settings" });
const serverList = (page: Page) => page.getByRole("list", { name: "Server" });
const starting = (names: string[]) => names.map((name) => new RegExp(`^${name}`));

/** The person's own way in: the account menu, then Settings. On the phone the menu comes first. */
async function openSettings(page: Page, root: string, phone: boolean) {
  await page.goto(`${root}/chats`);
  let presses = 0;
  const press = async (target: ReturnType<Page["getByRole"]>) => {
    if (phone) await target.tap();
    else await target.click();
    presses += 1;
  };
  if (phone) await press(page.getByRole("button", { name: "Open sidebar" }));
  await press(page.getByRole("button", { name: "Open account menu" }));
  await press(page.getByRole("link", { name: "Settings", exact: true }));
  return { press, presses: () => presses };
}

/** Where an address ends up, and every request the server refused on the way. */
async function answer(page: Page, url: string) {
  const refused = new Set<string>();
  const listen = (response: { url(): string; status(): number; request(): { method(): string } }) => {
    const { pathname } = new URL(response.url());
    if (pathname.startsWith("/api/") && response.status() >= 400) {
      refused.add(`${response.status()} ${response.request().method()} ${pathname}`);
    }
  };
  page.on("response", listen);
  await page.goto(url, { waitUntil: "networkidle" });
  await expect(main(page)).toBeVisible();
  if (url.endsWith("/company/export")) {
    // Network idle can precede the preview. The preview selects its first file
    // and replaces the address; compare the pages only once both have happened.
    await expect(main(page).getByText("README.md", { exact: true }).last()).toBeVisible();
    await expect(page).toHaveURL(`${url}/files/README.md`);
  }
  page.off("response", listen);
  return { at: at(page), refused: [...refused].sort() };
}

const BEHIND_THE_DOOR = [
  "company/settings/instance/environments", "company/settings/instance/access",
  "company/settings/instance/experimental", "company/settings/instance/plugins",
  "company/settings/instance/adapters", "company/export", "company/import", "skills",
  "company/settings/connections", "company/settings/secrets?tab=vaults", "company/settings",
  "company/settings/members", "activity/budgets", "costs", "approvals/pending", "apps/review",
];

/** Things only whoever runs the server may do. Hiding rows changes none of these answers. */
async function expectNotTheServerAdmin(who: Who, companyId: string) {
  const { request } = people[who];
  expect(await refusal(request, "admin/users"), `${who} lists the server's people`).toBe(403);
  expect(await refusal(request, "instance/settings/general", "PATCH", { censorUsernameInLogs: true }), `${who} changes a server setting`).toBe(403);
  expect(await refusal(request, "instance/settings/experimental", "PATCH", { enableAgentChat: false }), `${who} changes an experiment`).toBe(403);
  if (who === "member") {
    expect(await refusal(request, `companies/${companyId}/members`), "member lists members").toBe(403);
    expect(await refusal(request, `companies/${companyId}/archive`, "POST", {}), "member archives the organization").toBe(403);
  }
}

// A one-part trail is a heading; longer trails are navigation links.
const trail = (page: Page) => page.locator(".app-breadcrumb");
const settings = "/company/settings";
const server = `${settings}/instance/server`;

function secretTabs(page: Page, phone: boolean) {
  const picker = main(page).getByRole("combobox", { name: "Page section" });
  const item = (name: string) => main(page).getByRole(phone ? "option" : "tab", { name, exact: true });
  return {
    item,
    async expectSelected(name: string) {
      if (phone) await expect(picker.locator("option:checked")).toHaveText(name);
      else await expect(item(name)).toHaveAttribute("aria-selected", "true");
    },
    async select(name: string) {
      if (phone) await picker.selectOption({ label: name });
      else await item(name).click();
    },
  };
}

async function expectPageName(page: Page, name: string) {
  await expect(trail(page).getByText(name, { exact: true })).toBeVisible();
  await expect(page).toHaveTitle(new RegExp(`^${name} •`));
}

for (const [device, size] of [["computer", COMPUTER], ["phone", PHONE]] as const) {
  const phone = device === "phone";
  const rows = phone ? phoneList : sideList;

  test.describe(`${device}: short Settings`, () => {
    test("bookmarks without an organization lead the administrator and member into their own Settings", async ({ browser, playwright, baseURL }) => {
      await company(playwright, baseURL!, { member: true });
      for (const who of ["admin", "member"] as const) {
        const companies: { issuePrefix: string }[] = await call(people[who].request, "companies");
        for (const address of ["/settings", "/instance/settings"]) {
          await test.step(`${who} opens ${address} in a fresh browser`, async () => {
            const page = await visit(browser, who, size);
            await page.goto(baseURL + address);
            const destination = phone ? phoneList(page) : title(page, "You");
            await expect(destination).toBeVisible();
            expect(companies.map(({ issuePrefix }) =>
              `/${issuePrefix}${settings}/instance/${phone ? "home" : "profile"}`)).toContain(at(page));
            if (phone && address === "/settings") {
              await phoneList(page).getByRole("link", { name: "You", exact: true }).tap();
              const appearance = main(page).getByRole("group", { name: "Appearance" });
              await appearance.getByRole("button", { name: "Dark" }).tap();
              await page.reload();
              await expect(page.locator("html")).toHaveClass(/dark/);
              await appearance.getByRole("button", { name: "Light" }).tap();
              await expect(page.locator("html")).not.toHaveClass(/dark/);
            }
            await page.context().close();
          });
        }
      }
    });

    test("Outside vaults → Keys, reload, then Secrets from the vaults tab", async ({ browser, playwright, baseURL }) => {
      const { prefix } = await company(playwright, baseURL!, {});
      const page = await visit(browser, "admin", size);
      const keys = `/${prefix}${settings}/secrets`;
      const vaults = `${keys}?tab=vaults`;
      const tabs = secretTabs(page, phone);
      async function checkMenu(inVaults: boolean) {
        await main(page).getByRole("button", { name: "More secret actions" }).click();
        await expect(page.getByRole("menuitem", { name: "New folder" })).toBeVisible();
        await expect(page.getByRole("menuitem", { name: "Import from a vault" })).toHaveCount(inVaults ? 1 : 0);
        await page.keyboard.press("Escape");
      }
      async function checkKeys() {
        await tabs.expectSelected("Secrets");
        await expect(tabs.item("Vaults")).toHaveCount(0);
        expect(at(page)).toBe(keys);
        if (!phone) await expect(sideList(page).locator('[aria-current="page"]')).toHaveText("Keys");
        await checkMenu(false);
      }
      await page.goto(baseURL + vaults);
      await tabs.expectSelected("Vaults");
      await checkMenu(true);
      if (!phone) await expect(sideList(page).locator('[aria-current="page"]')).toHaveText("Server");
      await tabs.select("My secrets");
      await tabs.expectSelected("My secrets");
      expect(at(page)).toBe(keys);
      await page.goBack();
      await tabs.expectSelected("Vaults");
      if (phone) {
        await sideList(page).getByRole("link", { name: "Server" }).tap();
        await expect(serverList(page)).toBeVisible();
        await sideList(page).getByRole("link", { name: "Settings" }).tap();
      }
      await rows(page).getByRole("link", { name: "Keys" }).click();
      await checkKeys();
      await page.reload();
      await checkKeys();
      await page.goto(baseURL + vaults);
      await tabs.expectSelected("Vaults");
      await page.reload();
      await tabs.expectSelected("Vaults");
      await tabs.select("Secrets");
      await checkKeys();
      await page.reload();
      await checkKeys();
    });

    test("Access leads back to Server; Org tells each administrator what is there", async ({ browser, playwright, baseURL }) => {
      const { prefix } = await company(playwright, baseURL!, { role: "owner" });
      const root = `${baseURL}/${prefix}`;
      const page = await visit(browser, "admin", size);
      await page.goto(`${root}${settings}/instance/access`);
      await expect(title(page, "Instance Access")).toBeVisible();
      // On a repeated run the server has several owners with the same display name.
      const owner = main(page).getByRole("button", { name: people.owner.email });
      await owner.click();
      await expect(main(page).getByText(people.owner.email, { exact: true })).toHaveCount(2);
      await expect(main(page).getByRole("heading", { name: "Organization access" })).toBeVisible();
      expect(await owner.evaluate((el) => el.getBoundingClientRect().right)).toBeLessThanOrEqual(size.viewport!.width);
      expect(await main(page).evaluate((el) => el.scrollWidth - el.clientWidth)).toBeLessThanOrEqual(0);
      await trail(page).getByRole("navigation", { name: "breadcrumb" }).getByRole("link", { name: "Server" }).click();
      await expect(serverList(page)).toBeVisible();
      expect(at(page)).toBe(`/${prefix}${server}`);
      for (const who of ["admin", "owner"] as const) {
        const visitor = who === "admin" ? page : await visit(browser, who, size);
        await visitor.goto(root + settings);
        const link = main(visitor).getByRole("link", { name: "Server", exact: true });
        await expect(link).toBeVisible();
        const hint = main(visitor).getByText(/Budget owner, cards/);
        if (who === "admin") await expect(hint).toContainText("deployment, names in logs and backups");
        else await expect(hint).not.toContainText(/deployment|names in logs|backups/);
        await link.click();
        await expect(main(visitor).getByText("Budget owner", { exact: true })).toBeVisible();
        expect(at(visitor)).toBe(`/${prefix}${server}/general`);
      }
    });

    test("a member and an organization admin open People and type the Server address", async ({ browser, playwright, baseURL }) => {
      // Olga owns other organizations but is only an admin here.
      const org = await company(playwright, baseURL!, { member: true, role: "admin", agent: helper });
      const root = `${baseURL}/${org.prefix}`;
      const joins = `companies/${org.id}/join-requests`;
      const [pending] = await call(people.admin.request, `${joins}?status=pending_approval`);
      for (const who of ["member", "owner"] as const) {
        await test.step(who === "member" ? "member" : "organization admin", async () => {
          const page = await visit(browser, who, size);
          await openSettings(page, root, phone);
          await expect(rows(page).getByRole("link")).toHaveText(starting(ROWS));
          await expect(page.getByText("Administrators only", { exact: true })).toHaveCount(0);
          await rows(page).getByRole("link", { name: /^People/ }).click();
          await expect(main(page).getByText("You do not have permission to manage organization members.")).toBeVisible();
          await expect(main(page).getByRole("button", { name: "Approve agent" })).toHaveCount(0);
          expect(await refusal(people[who].request, `companies/${org.id}/members`)).toBe(403);
          if (who === "member") {
            expect(await refusal(people.member.request, `${joins}/${pending.id}/approve`, "POST", {})).toBe(403);
          } else {
            // The admin's separate right to review joins in the Inbox hasn't gone away.
            expect(await call(people.owner.request, `${joins}?status=pending_approval`)).toContainEqual(expect.objectContaining({ id: pending.id }));
          }
          await page.goto(root + server);
          await expect(main(page).getByText("Administrators only.")).toBeVisible();
          await expect(serverList(page).getByRole("link")).toHaveText(starting(SERVER_ROWS_OWNER));
          await expectNotTheServerAdmin(who, org.id);
          await page.context().close();
        });
      }
    });

    test("page names in the trail and title, and Settings beside Skills", async ({ browser, playwright, baseURL }) => {
      const org = await company(playwright, baseURL!, {});
      const root = `${baseURL}/${org.prefix}`;
      const page = await visit(browser, "admin", size);
      for (const [path, name] of [
        [`${settings}/connections`, "Models and checks"], [`${settings}/members`, "People"],
        [`${settings}/secrets`, "Keys"], ["/activity", "Activity and costs"],
      ] as const) {
        await page.goto(root + path);
        await expect(title(page, name)).toBeVisible();
        await expectPageName(page, name);
      }
      await page.goto(root + server);
      await serverList(page).getByRole("link", { name: /^Skills/ }).click();
      await expect(trail(page).getByText("Skills", { exact: true })).toBeVisible();
      if (!phone) await expect(sideList(page).getByRole("link")).toHaveText(starting([...ROWS, "Server"]));
      await sideList(page).getByRole("link", { name: "Server", exact: true }).click();
      await expect(serverList(page)).toBeVisible();
    });

    test("Connections keeps a saved Arcade connection and leads back from a category, plug-in and connected app", async ({ browser, playwright, baseURL }) => {
      const { id, prefix } = await company(playwright, baseURL!, {});
      const root = `${baseURL}/${prefix}`;
      const page = await visit(browser, "admin", size);
      const apps = main(page);
      const search = apps.getByRole("searchbox", { name: "Search connections" });
      const back = apps.getByRole("button", { name: "Connections", exact: true });
      // Save two actual connection records without signing in to a provider or
      // calling it: a gallery account and one without a parent plug-in.
      const save = (name: string, sourceTemplateKey?: string) => call(people.admin.request, `companies/${id}/tools/connections`, "POST", {
        name, applicationName: name, transport: "mcp_remote", enabled: true, status: "active",
        config: { url: `http://127.0.0.1:65535/${sourceTemplateKey ?? "local"}/mcp`, sourceTemplateKey },
      });
      await save("Studio Arcade", "arcade");
      const custom = await save("Studio calendar");
      await page.goto(root + "/apps");
      await apps.getByRole("button", { name: "Developer tools", exact: true }).click();
      await expect(page).toHaveURL(root + "/apps/category/developer");
      await back.click();
      await expect(page).toHaveURL(root + "/apps");
      await search.fill("Arcade");
      const tile = apps.locator('[data-app-slug="arcade"][data-connected="true"]');
      await expect(tile).toBeVisible();
      await tile.getByText("Arcade", { exact: true }).click();
      await expect(apps.getByRole("list", { name: "Connector list" })).toBeVisible();
      await back.click();
      await expect(page).toHaveURL(root + "/apps");
      await page.goto(`${root}/apps/${custom.id}/permissions`);
      await expect(apps.getByRole("heading", { name: /Studio calendar/ })).toBeVisible();
      await apps.getByRole("link", { name: "Back to Connections" }).click();
      await expect(page).toHaveURL(root + "/apps");
      await expect(search).toBeVisible();
    });

    test("a long join request fits People and the owner can approve the agent", async ({ browser, playwright, baseURL }) => {
      const agentName = "H".repeat(110);
      const capabilities = `https://example.test/${"x".repeat(320)}`;
      const org = await company(playwright, baseURL!, { role: "owner", agent: { agentName, capabilities } });
      await call(people.admin.request, `companies/${org.id}/agents`, "POST", {
        name: "Chief", role: "ceo", adapterType: "process", adapterConfig: { command: "true" },
      });
      const page = await visit(browser, "owner", size);
      await page.goto(`${baseURL}/${org.prefix}${settings}/members`);
      await expectPageName(page, "People");
      for (const text of [agentName, capabilities]) {
        const field = main(page).getByText(text, { exact: true });
        await expect(field).toBeVisible();
        expect.soft(await field.evaluate((el) => Math.max(el.getBoundingClientRect().right, el.scrollWidth))).toBeLessThanOrEqual(size.viewport!.width);
      }
      await main(page).getByRole("button", { name: "Approve agent" }).click();
      await expect(page.getByText("Join request approved", { exact: true })).toBeVisible();
      await expect(main(page).getByText("Pending agent joins")).toHaveCount(0);
      const approved = await call(people.admin.request, `companies/${org.id}/join-requests?status=approved&requestType=agent`);
      expect(approved).toContainEqual(expect.objectContaining({ agentName, status: "approved" }));
    });
  });
}

test("short Settings: a plug-in adds pages below Connections, even at home and server", async ({ browser, playwright, baseURL }) => {
  const org = await company(playwright, baseURL!, {});
  const root = `${baseURL}/${org.prefix}`;
  const example = path.resolve("packages/plugins/examples/plugin-kitchen-sink-example");
  execFileSync("pnpm", ["--filter", "@paperclipai/plugin-kitchen-sink-example", "build"], { stdio: "ignore" });

  // Install a private copy with two more real settings slots. Don't patch the example
  // or the running host. Its worker, UI and package dependencies are the example's.
  const fixture = mkdtempSync(path.join(example, ".settings-"));
  try {
    copyFileSync(path.join(example, "package.json"), path.join(fixture, "package.json"));
    cpSync(path.join(example, "dist"), path.join(fixture, "dist"), { recursive: true });
    const manifestFile = path.join(fixture, "dist/manifest.js");
    const { default: manifest } = await import(pathToFileURL(manifestFile).href);
    const slot = manifest.ui.slots.find((item: { type: string }) => item.type === "companySettingsPage");
    for (const routePath of ["home", "server"]) {
      manifest.ui.slots.push({ ...slot, id: `extra-${routePath}`, routePath, displayName: `Sink ${routePath}` });
    }
    writeFileSync(manifestFile, `export default ${JSON.stringify(manifest)};\n`);
    const installed = await call(people.admin.request, "plugins/install", "POST", { packageName: fixture, isLocalPath: true });
    try {
      for (const size of [COMPUTER, PHONE]) {
        const page = await visit(browser, "admin", size);
        await openSettings(page, root, size === PHONE);
        const list = size === PHONE ? phoneList(page) : sideList(page);
        const links = list.getByRole("link");
        const labels = ["You", "Org", "People", "Keys", "Connections", "Kitchen Sink", "Sink home", "Sink server", "Activity and costs"];
        if (size === COMPUTER) labels.push("Server");
        await expect(links).toHaveText(starting(labels));
        for (const [label, slug] of [["Kitchen Sink", "kitchen-sink"], ["Sink home", "home"], ["Sink server", "server"]] as const) {
          await list.getByRole("link", { name: label, exact: true }).click();
          await expect(main(page).getByText("Mounted inside company settings")).toBeVisible();
          expect(at(page)).toBe(`/${org.prefix}${settings}/${slug}`);
          if (size === COMPUTER) {
            await expect(list.locator('[aria-current="page"]')).toHaveText(label);
            if (slug === "kitchen-sink") await picture(page, "admin-plugin-page");
          } else {
            await sideList(page).getByRole("link", { name: "Settings" }).tap();
            await expect(phoneList(page)).toBeVisible();
          }
        }
        await page.context().close();
      }
    } finally {
      await call(people.admin.request, `plugins/${installed.id}`, "DELETE");
    }
  } finally {
    rmSync(fixture, { recursive: true, force: true });
  }
});

test("short Settings: More on the full sidebar and hiding Keys on the short list", async ({ browser, playwright, baseURL }) => {
  const { prefix } = await company(playwright, baseURL!, { member: true });
  const app = await restartableApp();
  const root = `${app.origin}/${prefix}`;
  try {
    // More → Settings exists only in the full sidebar. In the short one More is
    // solely for unpinned pages; the account menu is the way into Settings.
    await app.start(false);
    for (const size of [COMPUTER, PHONE]) {
      for (const who of ["admin", "member"] as const) {
        const page = await visit(browser, who, size);
        await page.goto(`${root}/chats`);
        if (size === PHONE) await page.getByRole("button", { name: "Open sidebar" }).tap();
        await page.getByRole("button", { name: "More workspace pages" }).click();
        await page.getByRole("dialog", { name: "More workspace pages" }).getByRole("link", { name: "Settings" }).click();
        await expect(title(page, "General")).toBeVisible();
        expect(at(page)).toBe(`/${prefix}${settings}`);
        await page.goto(`${root}${settings}/secrets?tab=vaults`);
        const tabs = secretTabs(page, size === PHONE);
        await tabs.expectSelected("Secrets");
        await tabs.select("Vaults");
        await tabs.expectSelected("Vaults");
        await tabs.select("Secrets");
        await tabs.expectSelected("Secrets");
        expect(at(page)).toBe(`/${prefix}${settings}/secrets?tab=vaults`);
        await page.context().close();
      }
    }
    await app.start("navigation.advanced,company.secrets");
    for (const size of [COMPUTER, PHONE]) {
      const page = await visit(browser, "admin", size);
      await openSettings(page, root, size === PHONE);
      const visible = ROWS.filter((row) => row !== "Keys");
      if (size === PHONE) await expect(phoneList(page).getByRole("link")).toHaveText(starting(visible));
      else await expect(sideList(page).getByRole("link")).toHaveText(starting([...visible, "Server"]));
      await page.getByRole("link", { name: /^Server/ }).click();
      await expect(serverList(page).getByRole("link")).toHaveText(starting(SERVER_ROWS_ADMIN.filter((row) => row !== "Outside vaults")));
      await page.context().close();
    }
  } finally {
    await app.close();
  }
});

test.describe("computer", () => {
  test.use(COMPUTER);

  test("the person who runs the server: six rows, the Server door and what each row holds", async ({ browser, playwright, baseURL }) => {
    const org = await company(playwright, baseURL!);
    const root = `${baseURL}/${org.prefix}`;
    const page = await visit(browser, "admin", COMPUTER);

    await test.step("Settings opens on You, beside six rows and the door", async () => {
      await openSettings(page, root, false);
      await expect(title(page, "You")).toBeVisible();
      expect(at(page)).toBe(`/${org.prefix}/company/settings/instance/profile`);
      await expect(sideList(page).getByRole("link")).toHaveText(starting([...ROWS, "Server"]));
      await expect(sideList(page)).toContainText("Administrators only");
      await picture(page, "admin-you");
    });

    await test.step("The theme is the person's own and stays", async () => {
      const own = await visit(browser, "admin", COMPUTER);
      await own.goto(`${root}/company/settings/instance/profile`);
      const theme = main(own).getByRole("group", { name: "Appearance" });
      await theme.getByRole("button", { name: "Dark" }).click();
      await expect(own.locator("html")).toHaveClass(/dark/);
      await own.reload();
      await expect(own.locator("html")).toHaveClass(/dark/);
      await theme.getByRole("button", { name: "Light" }).click();
      await expect(own.locator("html")).not.toHaveClass(/dark/);
      await own.context().close();
    });

    await test.step("Org holds what an owner decides", async () => {
      await sideList(page).getByRole("link", { name: "Org", exact: true }).click();
      await expect(title(page, "Org")).toBeVisible();
      for (const text of ["Require approval for new hires", "Smarties talk across orgs", "Default decision owner"]) {
        await expect(main(page).getByText(text, { exact: true })).toBeVisible();
      }
      await expect(main(page).getByRole("button", { name: "Emergency STOP" })).toBeVisible();
      await expect(main(page).getByText("Budget owner", { exact: true })).toHaveCount(0);
      await expect(main(page).getByRole("button", { name: "Archive organization" })).toHaveCount(0);
      await picture(page, "admin-org");
    });

    await test.step("People holds members, invites and join requests", async () => {
      await sideList(page).getByRole("link", { name: /^People/ }).click();
      await expect(title(page, "People")).toBeVisible();
      await expect(main(page).getByRole("cell", { name: people.member.email })).toBeVisible();
      await expect(main(page).getByRole("tab", { name: "Invites" })).toBeVisible();
      await expect(main(page).getByText("Pending agent joins")).toBeVisible();
      await picture(page, "admin-people");
      await main(page).getByRole("button", { name: "Reject agent" }).click();
      await expect(main(page).getByText("Pending agent joins")).toHaveCount(0);
      expect(await call(people.admin.request, `companies/${org.id}/join-requests?status=pending_approval`)).toEqual([]);
    });

    await test.step("Keys has no outside vaults", async () => {
      await sideList(page).getByRole("link", { name: "Keys", exact: true }).click();
      await expect(title(page, "Keys")).toBeVisible();
      await expect(main(page).getByRole("tab")).toHaveText([/^Secrets/, /^My secrets/, /^Proposals/]);
      await picture(page, "admin-keys");
    });

    await test.step("Connections is one page without the ways that are out of sight", async () => {
      await sideList(page).getByRole("link", { name: "Connections", exact: true }).click();
      await expect(main(page).getByText("Connections", { exact: true }).first()).toBeVisible();
      await expect(main(page).getByLabel("App filters").locator("button")).toHaveText(["All", "Installed"]);
      await expect(main(page).getByRole("link", { name: /Reviews/ })).toHaveCount(0);
      await main(page).getByRole("button", { name: "Add", exact: true }).click();
      await expect(page.getByRole("menuitem")).toHaveText([/^Assistant connection/]);
      await page.keyboard.press("Escape");
      const search = main(page).getByRole("searchbox", { name: "Search connections" });
      for (const name of ["Composio", "Arcade", "Tailscale"]) {
        await search.fill(name);
        await expect(main(page).getByText(`No connectors match “${name}”.`)).toBeVisible();
      }
      await picture(page, "admin-connections-nothing-hidden-found");
    });

    await test.step("Activity and costs shows the two, and the other addresses still open", async () => {
      await sideList(page).getByRole("link", { name: "Activity and costs" }).click();
      await expect(title(page, "Activity and costs")).toBeVisible();
      await expect(main(page).getByRole("tablist").first().getByRole("tab")).toHaveText(["Activity", "Costs"]);
      await picture(page, "admin-activity");
      await page.goto(`${root}/activity/timeline`);
      await expect(main(page).getByRole("tab", { name: "Timeline" })).toHaveAttribute("aria-selected", "true");
    });

    await test.step("The door opens what only whoever runs the server needs", async () => {
      await sideList(page).getByRole("link", { name: "Server", exact: true }).click();
      await expect(title(page, "Server")).toBeVisible();
      await expect(serverList(page).getByRole("link")).toHaveText(starting(SERVER_ROWS_ADMIN));
      await picture(page, "admin-server");
      const addresses = [
        "company/settings/instance/server/general", "skills", "company/settings/instance/environments",
        "company/settings/instance/access", "company/settings/instance/experimental",
        "company/settings/instance/plugins", "company/settings/instance/adapters",
        "company/settings/connections", "company/settings/secrets?tab=vaults", "company/export", "company/import",
      ];
      for (const [index, address] of addresses.entries()) {
        await page.goto(`${root}/company/settings/instance/server`);
        await serverList(page).getByRole("link").nth(index).click();
        await expect.poll(() => at(page), SERVER_ROWS_ADMIN[index]).toContain(`/${org.prefix}/${address}`);
        await expect(main(page).getByText("Page not found")).toHaveCount(0);
      }
    });

    await test.step("Server, General holds the server's part, without what is gone", async () => {
      await page.goto(`${root}/company/settings/instance/server/general`);
      await expect(title(page, "General")).toBeVisible();
      for (const text of ["Budget owner", "Instructions prefix for new agents", "Deployment and auth", "Backup retention", "Censor username in logs"]) {
        await expect(main(page).getByText(text, { exact: true })).toBeVisible();
      }
      await expect(main(page).getByRole("button", { name: "Archive organization" })).toBeVisible();
      await expect(main(page).getByText("AI feedback sharing")).toHaveCount(0);
      await expect(main(page).getByRole("button", { name: "Sign out" })).toHaveCount(0);
      await picture(page, "admin-server-general");
    });

    await test.step("Outside vaults opens from the door", async () => {
      await page.goto(`${root}/company/settings/instance/server`);
      await serverList(page).getByRole("link", { name: /^Outside vaults/ }).click();
      await expect(main(page).getByRole("tab", { name: "Vaults" })).toHaveAttribute("aria-selected", "true");
      await picture(page, "admin-vaults");
    });

    await test.step("Back to app leaves Settings for the home page", async () => {
      const back = page.getByRole("link", { name: "Back to app" });
      await expect(back).toHaveAttribute("href", "/");
      await back.click();
      await expect.poll(() => at(page)).not.toMatch(/\/(company|chats)(\/|$)/);
    });
    await page.context().close();
  });

  test("an owner who does not run the server, and an ordinary member", async ({ browser, playwright, baseURL }) => {
    const org = await company(playwright, baseURL!);
    const root = `${baseURL}/${org.prefix}`;

    await test.step("The owner sees the door, with only the rows he can use", async () => {
      const page = await visit(browser, "owner", COMPUTER);
      await openSettings(page, root, false);
      await expect(title(page, "You")).toBeVisible();
      await expect(sideList(page).getByRole("link")).toHaveText(starting([...ROWS, "Server"]));
      await sideList(page).getByRole("link", { name: "Server", exact: true }).click();
      await expect(serverList(page).getByRole("link")).toHaveText(starting(SERVER_ROWS_OWNER));
      await picture(page, "owner-server");
      await serverList(page).getByRole("link", { name: /^General/ }).click();
      await expect(main(page).getByText("Budget owner", { exact: true })).toBeVisible();
      await expect(main(page).getByRole("button", { name: "Archive organization" })).toBeVisible();
      await expect(main(page).getByText("Deployment and auth")).toHaveCount(0);
      await expect(main(page).getByText("Backup retention")).toHaveCount(0);
      await picture(page, "owner-server-general");
      await expectNotTheServerAdmin("owner", org.id);
      await page.context().close();
    });

    await test.step("The member sees the six rows and no door", async () => {
      const page = await visit(browser, "member", COMPUTER);
      await openSettings(page, root, false);
      await expect(title(page, "You")).toBeVisible();
      await expect(sideList(page).getByRole("link")).toHaveText(starting(ROWS));
      await expect(sideList(page)).not.toContainText("Administrators only");
      await picture(page, "member-you");
      await sideList(page).getByRole("link", { name: "Org", exact: true }).click();
      await expect(title(page, "Org")).toBeVisible();
      await expect(main(page).getByText("Budget owner, cards and AI billing are under")).toHaveCount(0);
      await picture(page, "member-org");
      await expectNotTheServerAdmin("member", org.id);
      await page.context().close();
    });
  });

  for (const who of ["admin", "owner", "member"] as const) {
    test(`${who}: every address behind the door answers as it does without the short menus`, async ({ browser, playwright, baseURL }) => {
      const org = await company(playwright, baseURL!);
      const today = await restartableApp();
      try {
        await today.start(false);
        const page = await visit(browser, who, COMPUTER);
        for (const address of BEHIND_THE_DOOR) {
          await test.step(address, async () => {
            const without = await answer(page, `${today.origin}/${org.prefix}/${address}`);
            expect(await answer(page, `${baseURL}/${org.prefix}/${address}`)).toEqual(without);
          });
        }
        if (who === "admin") {
          await test.step("Without the short menus the settings list is today's", async () => {
            await page.goto(`${today.origin}/${org.prefix}/company/settings`);
            await expect(title(page, "General")).toBeVisible();
            await expect(sideList(page).getByRole("link", { name: "Environments" })).toBeVisible();
            await expect(sideList(page).getByRole("link", { name: "Server", exact: true })).toHaveCount(0);
            await expect(main(page).getByText("AI feedback sharing")).toBeVisible();
            await picture(page, "without-short-menus");
          });
        }
        await page.context().close();
      } finally {
        await today.close();
      }
    });
  }
});

test.describe("phone", () => {
  test.use(PHONE);

  test("Settings is a list first, and one press opens each row and the door", async ({ browser, playwright, baseURL }) => {
    const org = await company(playwright, baseURL!);
    const root = `${baseURL}/${org.prefix}`;

    const page = await visit(browser, "admin", PHONE);
    await openSettings(page, root, true);
    await expect(phoneList(page).getByRole("link")).toHaveText(starting(ROWS));
    await expect(page.getByRole("list", { name: "Administrators only" }).getByRole("link")).toHaveText(/^Server/);
    await picture(page, "admin-phone-list");

    for (const [row, heading] of [["You", "You"], ["Org", "Org"], ["People", "People"], ["Keys", "Keys"], ["Activity and costs", "Activity and costs"]] as const) {
      await test.step(`One press opens ${row}, one press leads back`, async () => {
        await phoneList(page).getByRole("link", { name: starting([row])[0] }).tap();
        await expect(title(page, heading)).toBeVisible();
        await picture(page, `admin-phone-${row.split(" ")[0]!.toLowerCase()}`);
        await sideList(page).getByRole("link", { name: "Settings" }).tap();
        await expect(phoneList(page)).toBeVisible();
      });
    }
    await test.step("Connections", async () => {
      await phoneList(page).getByRole("link", { name: "Connections" }).tap();
      await expect(main(page).getByLabel("App filters").locator("button")).toHaveText(["All", "Installed"]);
      await picture(page, "admin-phone-connections");
      await sideList(page).getByRole("link", { name: "Settings" }).tap();
    });
    await test.step("The door, one page behind it, and the way back", async () => {
      await page.getByRole("list", { name: "Administrators only" }).getByRole("link").tap();
      await expect(serverList(page).getByRole("link")).toHaveText(starting(SERVER_ROWS_ADMIN));
      await picture(page, "admin-phone-server");
      await serverList(page).getByRole("link", { name: /^Access/ }).tap();
      await expect(title(page, "Instance Access")).toBeVisible();
      await picture(page, "admin-phone-access");
      await sideList(page).getByRole("link", { name: "Server" }).tap();
      await expect(serverList(page)).toBeVisible();
    });
    await page.context().close();

    await test.step("The owner's door on the phone", async () => {
      const owner = await visit(browser, "owner", PHONE);
      await openSettings(owner, root, true);
      await owner.getByRole("list", { name: "Administrators only" }).getByRole("link").tap();
      await expect(serverList(owner).getByRole("link")).toHaveText(starting(SERVER_ROWS_OWNER));
      await picture(owner, "owner-phone-server");
      await owner.context().close();
    });
  });

  test("a member changes their own password in four presses", async ({ browser, playwright, baseURL }) => {
    const org = await company(playwright, baseURL!);
    const page = await visit(browser, "member", PHONE);
    const way = await openSettings(page, `${baseURL}/${org.prefix}`, true);
    await expect(phoneList(page).getByRole("link")).toHaveText(starting(ROWS));
    await expect(page.getByRole("list", { name: "Administrators only" })).toHaveCount(0);
    await picture(page, "member-phone-list");
    await way.press(phoneList(page).getByRole("link", { name: "You", exact: true }));
    await expect(page.getByLabel("Current password")).toBeVisible();
    expect(way.presses()).toBe(4);
    await picture(page, "member-phone-you");

    const next = randomUUID();
    await page.getByLabel("Current password").fill(people.member.password);
    await page.getByLabel("New password", { exact: true }).fill(next);
    await page.getByLabel("Confirm new password").fill(next);
    await page.getByRole("button", { name: "Change password" }).tap();
    await expect(page.getByText("Password changed.")).toBeVisible();
    await picture(page, "member-phone-password-changed");
    const check = await openSession(playwright, baseURL!);
    await call(check, "auth/sign-in/email", "POST", { email: people.member.email, password: next });
    await check.dispose();
    people.member.password = next;
    await page.context().close();
  });
});
