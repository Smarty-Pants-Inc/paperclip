import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import path from "node:path";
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
  expect(response.ok(), `${method} ${route}: ${response.status()}`).toBe(true);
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

/** A company of its own, with the owner and the member in it and one agent asking to join. */
async function company(playwright: PlaywrightWorkerArgs["playwright"], origin: string) {
  const admin = people.admin.request;
  const created = await call(admin, "companies", "POST", { name: `Settings studio ${randomUUID()}` });
  for (const [who, humanRole] of [["owner", "owner"], ["member", "operator"]] as const) {
    const invite = await call(admin, `companies/${created.id}/invites`, "POST", { allowedJoinTypes: "human", humanRole });
    const accepted = await call(people[who].request, `invites/${invite.token}/accept`, "POST", { requestType: "human" });
    expect(accepted.status, `${who} joins`).toBe("approved");
  }
  const invite = await call(admin, `companies/${created.id}/invites`, "POST", { allowedJoinTypes: "agent" });
  const outside = await openSession(playwright, origin);
  await call(outside, `invites/${invite.token}/accept`, "POST", {
    requestType: "agent", agentName: "Helper Hana", adapterType: "claude_local", capabilities: "Answers questions",
  });
  await outside.dispose();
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
  page.off("response", listen);
  await expect(main(page)).toBeVisible();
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
      const theme = main(own).getByRole("group", { name: "Theme" });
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
        "company/settings/server/general", "skills", "company/settings/instance/environments",
        "company/settings/instance/access", "company/settings/instance/experimental",
        "company/settings/instance/plugins", "company/settings/instance/adapters",
        "company/settings/connections", "company/settings/secrets?tab=vaults", "company/export", "company/import",
      ];
      for (const [index, address] of addresses.entries()) {
        await page.goto(`${root}/company/settings/server`);
        await serverList(page).getByRole("link").nth(index).click();
        await expect.poll(() => at(page), SERVER_ROWS_ADMIN[index]).toContain(`/${org.prefix}/${address}`);
        await expect(main(page).getByText("Page not found")).toHaveCount(0);
      }
    });

    await test.step("Server, General holds the server's part, without what is gone", async () => {
      await page.goto(`${root}/company/settings/server/general`);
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
      await page.goto(`${root}/company/settings/server`);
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

  test("a page that a plug-in adds to Settings stands below Connections", async ({ browser, playwright, baseURL }) => {
    const org = await company(playwright, baseURL!);
    const example = "packages/plugins/examples/plugin-kitchen-sink-example";
    execFileSync("pnpm", ["--filter", "@paperclipai/plugin-kitchen-sink-example", "build"], { stdio: "ignore" });
    const installed = await call(people.admin.request, "plugins/install", "POST", { packageName: path.resolve(example), isLocalPath: true });
    try {
      const page = await visit(browser, "admin", COMPUTER);
      await page.goto(`${baseURL}/${org.prefix}/company/settings/kitchen-sink`);
      await expect(sideList(page).getByRole("link")).toHaveText(
        starting(["You", "Org", "People", "Keys", "Connections", "Kitchen Sink", "Activity and costs", "Server"]),
      );
      await picture(page, "admin-plugin-page");
      await page.context().close();
    } finally {
      await call(people.admin.request, `plugins/${installed.id}/disable`, "POST", {});
    }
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
