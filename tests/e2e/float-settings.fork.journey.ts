import type { Locator, Page, TestInfo } from "@playwright/test";
import { expect, test, type Float, type Person } from "./float.shared";
import { goTo, goToSettings, openTask } from "./float.ways";

// Settings, the Dashboard and the pages that have no drawing of their own, with the Float look, as a person meets them:
// reached through the app's menus, used, and found saved after a reload. Where two roles see different things, both are
// here. Stopping all work comes last: it stops everything in its company.

const WAIT = { timeout: 45_000 };
const onPhone = (page: Page) => page.viewportSize()!.width < 768;

async function picture(page: Page, testInfo: TestInfo, name: string) {
  await page.screenshot({ path: testInfo.outputPath(`${name}.png`), fullPage: true });
}

/** The page's own title. A top bar with one step in it repeats it, so look in the page. */
const title = (page: Page, name: string) => page.getByRole("main").getByRole("heading", { level: 1, name, exact: true });

/** An agent that runs a program that does nothing. No AI is called. */
const idleAgent = (float: Float, name: string) => float.owner.ok("POST", `/api/companies/${float.company.id}/agents`, {
  name,
  role: "general",
  adapterType: "process",
  adapterConfig: { command: process.execPath, args: ["-e", ""] },
});

async function openDashboard(person: Person) {
  const page = await person.open("/inbox");
  await goTo(page, "Dashboard");
  await expect(title(page, "Dashboard")).toBeVisible(WAIT);
  return page;
}

test("Dashboard: from the menu, without agents, then with an agent and a task", async ({ float }, testInfo) => {
  const { company, owner, member, reader } = float;
  let page = await openDashboard(owner);
  // A company without agents: as today, the app lays the offer of a first agent over the empty page.
  await expect(page.getByTestId("onboarding-wizard")).toContainText("Create your first agent", WAIT);
  await picture(page, testInfo, "dashboard-first-agent");

  await idleAgent(float, "Night Baker");
  await member.ok("POST", `/api/companies/${company.id}/issues`, { title: "Order new cards" });
  await page.reload();
  await expect(page.getByRole("heading", { name: "Now", exact: true })).toBeVisible(WAIT);
  await expect(page.getByRole("heading", { name: "Last 14 days", exact: true })).toBeVisible();
  await expect(page.getByRole("main").getByText("Order new cards").first()).toBeVisible(WAIT);
  await expect(page.getByTestId("onboarding-wizard")).toHaveCount(0);
  await picture(page, testInfo, "dashboard");
  // The four numbers are one kind of card, and each date under a chart is one line.
  const cards = page.getByRole("main").locator('div.grid[class~="xl:grid-cols-4"] > div.rounded-lg, div.grid[class~="xl:grid-cols-4"] > a > div.rounded-lg');
  await expect(cards).toHaveCount(4);
  for (const card of await cards.all()) await expect(card).not.toHaveCSS("box-shadow", "none");
  const dates = await page.getByRole("main").getByText(/^\d{1,2}\/\d{1,2}$/).all();
  expect(dates.length).toBeGreaterThan(0);
  for (const date of dates) expect((await date.boundingBox())!.height).toBeLessThan(20);
  await page.getByRole("link", { name: /Tasks In Progress/ }).click();
  await expect(page).toHaveURL(/\/issues/);

  page = await openDashboard(reader);
  await expect(page.getByRole("main").getByText("Order new cards").first()).toBeVisible(WAIT);
});

test("Dashboard stands where every Float page stands", async ({ float }, testInfo) => {
  await idleAgent(float, "Night Baker"); // without an agent the offer of a first one lies over the Dashboard
  const page = await float.owner.open("/inbox");
  const phone = onPhone(page);
  // On the computer also in a smaller window, where the column begins right beside the app's sidebar.
  for (const width of phone ? [page.viewportSize()!.width] : [1440, 1024]) {
    await page.setViewportSize({ width, height: page.viewportSize()!.height });
    await goTo(page, "Dashboard");
    await expect(title(page, "Dashboard")).toBeVisible(WAIT);
    const heading = (await title(page, "Dashboard").boundingBox())!;
    if (phone) {
      expect(Math.abs(heading.x - 16)).toBeLessThanOrEqual(1);
    } else {
      // The shared column, with its own side padding; the frame of the Float look decides where that column stands.
      await expect(page.getByRole("main").locator(".fl-page")).toBeVisible();
      const column = (await page.getByRole("main").locator(".fl-page").boundingBox())!;
      expect(Math.abs(heading.x - column.x - 28)).toBeLessThanOrEqual(1);
    }
    await picture(page, testInfo, `column-${width}`);
    // Once the Inbox is a Float page too, the two titles are at the same edge and height.
    await goTo(page, "Inbox");
    await page.waitForLoadState("networkidle").catch(() => {});
    if (await title(page, "Inbox").count()) {
      const inbox = (await title(page, "Inbox").boundingBox())!;
      expect(Math.abs(heading.x - inbox.x)).toBeLessThanOrEqual(1);
      expect(Math.abs(heading.y - inbox.y)).toBeLessThanOrEqual(1);
    }
  }
});

test("A page nobody drew carries the mark for the look, and a task does not", async ({ float }, testInfo) => {
  const { company, owner, member } = float;
  await idleAgent(float, "Night Baker");
  await member.ok("POST", `/api/companies/${company.id}/issues`, { title: "Order new cards", status: "todo" });
  const page = await owner.open("/goals");
  const main = page.locator("#main-content");
  await expect(main.getByRole("button").first()).toBeVisible(WAIT);
  await expect(main).toHaveClass(/\bfloat-shared\b/);
  await picture(page, testInfo, "goals");
  await openTask(page, "Order new cards");
  await expect(page).toHaveURL(/\/issues\/[^/]+$/, WAIT);
  await expect(main).not.toHaveClass(/\bfloat-shared\b/);
  await page.goto(float.url("/chats/night-baker"));
  await expect(main.getByTestId("task-chat-composer-input").last()).toBeVisible(WAIT);
  await expect(main).not.toHaveClass(/\bfloat-shared\b/);
});

test("Dashboard: one can read what each agent is at", async ({ float }, testInfo) => {
  const { company, owner } = float;
  // The name of a file, longer than one line.
  const file = testInfo.project.name === "phone" ? "supercalifragilisticexpialidocious_prices_summer.xlsx" : "supercalifragilistic.xlsx";
  for (const [name, title] of [["Night Baker", "Check the oven"], ["Shop lead", "Pay the flour invoice"], ["Archivist", file]] as const) {
    const agent = await idleAgent(float, name) as { id: string };
    await owner.ok("POST", `/api/companies/${company.id}/issues`, { title, status: "todo", assigneeAgentId: agent.id });
  }
  const page = await openDashboard(owner);
  for (const width of onPhone(page) ? [390] : [1280, 1440, 1920]) {
    await page.setViewportSize({ width, height: page.viewportSize()!.height });
    for (const title of ["Check the oven", "Pay the flour invoice", file]) {
      const words = page.getByRole("main").locator(".dashboard-agent-card").getByText(title, { exact: true });
      await expect(words).toBeVisible(WAIT);
      // Nothing of it ends in dots.
      await expect.poll(() => words.evaluate((text) => text.scrollWidth <= text.clientWidth && text.scrollHeight <= text.clientHeight + 1), `${title} at ${width}`).toBe(true);
    }
    await picture(page, testInfo, `agents-${width}`);
  }
});

/** The account menu, then "Settings". A phone shows the list; a computer has it beside the first page. */
async function openSettings(page: Page): Promise<Locator> {
  // Until Float's own bar is there, a phone has the account menu in its sidebar's drawer.
  const ours = page.getByRole("navigation", { name: "Mobile navigation" }).locator(".fl-place-name").first();
  const drawer = page.getByRole("button", { name: "Open sidebar" });
  if (onPhone(page)) await expect(ours.or(drawer).first()).toBeVisible(WAIT);
  if (onPhone(page) && !(await ours.count())) {
    await drawer.click();
    await page.getByRole("button", { name: "Open account menu" }).filter({ visible: true }).click();
    await page.getByRole("dialog", { name: "Account" }).getByRole("link", { name: "Settings", exact: true }).click();
  } else {
    await goToSettings(page);
  }
  const list = onPhone(page) ? page.getByRole("list", { name: "Settings" }) : page.getByRole("navigation", { name: "Settings" });
  await expect(list).toBeVisible(WAIT);
  return list;
}

const row = (list: Locator, name: string) => list.getByRole("link", { name: new RegExp(`^${name}`) });


/** Who may not read the member list sees the decision owner's name, and no choice. */
async function expectOwnerName(page: Page, name: string) {
  const line = page.getByTestId("company-settings-decisions-section");
  await expect(line).toContainText(name, WAIT);
  await expect(line.getByRole("combobox")).toHaveCount(0);
  await expect(page.getByText("Not allowed")).toHaveCount(0);
}

async function goToSettingsPage(person: Person, name: "You" | "Org" | "People" | "Keys"): Promise<Page> {
  const page = await person.open("/inbox");
  await row(await openSettings(page), name).click();
  await expect(title(page, name)).toBeVisible(WAIT);
  return page;
}

/** An agent that runs a few lines of JavaScript on the server. No AI is called. */
async function scriptAgent(float: Float, name: string, script: string, role = "general") {
  return float.owner.ok<{ id: string }>("POST", `/api/companies/${float.company.id}/agents`, {
    name,
    role,
    adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["-e", script] },
  });
}

test("Settings shows each person the pages that answer them", async ({ float }, testInfo) => {
  const { owner, member, reader } = float;
  for (const [person, people, keys] of [[owner, 1, 1], [member, 0, 1], [reader, 0, 0]] as const) {
    const page = await person.open("/inbox");
    const list = await openSettings(page);
    await expect(row(list, "You")).toBeVisible(WAIT);
    await expect(row(list, "Org")).toBeVisible();
    await page.waitForLoadState("networkidle");
    await expect(row(list, "People")).toHaveCount(people);
    await expect(row(list, "Keys")).toHaveCount(keys);
    // The list is the page on a phone, under its title. Beside the pages on a computer it needs no way out of its own.
    if (onPhone(page)) await expect(title(page, "Settings")).toBeVisible();
    else await expect(page.getByRole("link", { name: "Back to app" }).filter({ visible: true })).toHaveCount(0);
    await picture(page, testInfo, `settings-${person.name.split(" ")[0]}`);
  }
  // A row that is left out takes no right away: its address still opens, and the server answers as before.
  const page = await member.open("/company/settings/members");
  await expect(page.getByText("You do not have permission to manage organization members.")).toBeVisible(WAIT);
});

test("You: a person changes name, look, password and inbox, and finds them after a reload", async ({ float }, testInfo) => {
  const { member } = float;
  const page = await goToSettingsPage(member, "You");
  await expect(page.getByLabel("Email")).toHaveValue(member.email);
  await picture(page, testInfo, "you");

  await page.getByLabel("Name", { exact: true }).fill("Mia Newname");
  await page.getByRole("button", { name: "Save profile" }).click();
  await expect(page.getByRole("button", { name: "Save profile" })).toHaveCount(0, WAIT);
  const look = page.getByRole("group", { name: "Appearance" });
  await look.getByRole("button", { name: "Dark" }).click();
  await expect(page.locator("html")).toHaveClass(/\bdark\b/);
  await page.getByRole("radio", { name: /^Off/ }).click();
  await page.getByRole("button", { name: "Save", exact: true }).click();
  await expect(page.getByRole("status").filter({ hasText: "Saved" })).toBeVisible(WAIT);

  await page.reload();
  await expect(page.getByLabel("Name", { exact: true })).toHaveValue("Mia Newname", WAIT);
  await expect(look.getByRole("button", { name: "Dark" })).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator("html")).toHaveClass(/\bdark\b/);
  await expect(page.getByRole("radio", { name: /^Off/ })).toBeChecked(WAIT);

  const changePassword = async (current: string) => {
    await page.getByLabel("Current password").fill(current);
    await page.getByLabel("New password", { exact: true }).fill("made-up-password-new");
    await page.getByLabel("Confirm new password").fill("made-up-password-new");
    await page.getByRole("button", { name: "Change password" }).click();
  };
  await changePassword("not-the-password");
  await expect(page.getByText("That isn't your current password.")).toBeVisible(WAIT);
  await picture(page, testInfo, "you-password-refused");
  await changePassword(member.password);
  await expect(page.getByText("Password changed.")).toBeVisible(WAIT);
  expect(await member.status("POST", "/api/auth/sign-in/email", { email: member.email, password: "made-up-password-new" })).toBe(200);
});

test("Org: the owner changes it, a member may not switch everything, and a reader changes nothing", async ({ float }, testInfo) => {
  const { owner, member, reader } = float;
  let page = await goToSettingsPage(owner, "Org");
  await picture(page, testInfo, "org-owner");
  await expect(page.getByRole("button", { name: "The display name for your organization." })).toBeVisible();
  const name = `${float.company.name} and Cakes`;
  await page.getByLabel("Name", { exact: true }).fill(name);
  await page.getByLabel("What it does", { exact: true }).fill("Bakes bread.");
  await page.getByRole("button", { name: "Save changes" }).click();
  await expect(page.getByRole("button", { name: "Save changes" })).toHaveCount(0, WAIT);
  const hiring = page.getByRole("switch", { name: "Ask before anyone is hired" });
  const talking = page.getByRole("switch", { name: "Smarties may talk with other orgs" });
  await hiring.click();
  await expect(hiring).toBeChecked(WAIT);
  await talking.click();
  await expect(talking).not.toBeChecked(WAIT);
  const decides = page.getByTestId("company-settings-default-decision-owner");
  await decides.selectOption({ label: "Mia Member" });
  await expect(page.getByTestId("company-settings-decisions-section")).toContainText("Saved", WAIT);
  // A square of one dot is a logo too.
  const dot = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==", "base64");
  await page.getByLabel("Logo", { exact: true }).setInputFiles({ name: "logo.png", mimeType: "image/png", buffer: dot });
  await expect(page.getByRole("button", { name: "Remove logo" })).toBeVisible(WAIT);

  await page.reload();
  await expect(page.getByLabel("Name", { exact: true })).toHaveValue(name, WAIT);
  await expect(page.getByLabel("What it does", { exact: true })).toHaveValue("Bakes bread.");
  await expect(hiring).toBeChecked();
  await expect(talking).not.toBeChecked();
  await expect(decides.locator("option:checked")).toHaveText("Mia Member", WAIT);
  await page.getByRole("button", { name: "Remove logo" }).click();
  await expect(page.getByRole("button", { name: "Upload logo" })).toBeVisible(WAIT);

  page = await goToSettingsPage(member, "Org");
  await expect(page.getByRole("switch", { name: "Smarties may talk with other orgs" })).toBeDisabled(WAIT);
  await expect(page.getByText("Only an owner of this org or an instance admin can change this.")).toBeVisible();
  await expectOwnerName(page, "Mia Member");
  await picture(page, testInfo, "org-member");

  page = await goToSettingsPage(reader, "Org");
  await expectOwnerName(page, "Mia Member");
  await page.getByLabel("What it does", { exact: true }).fill("Burns bread.");
  await page.getByRole("button", { name: "Save changes" }).click();
  await expect(page.getByRole("alert").filter({ hasText: "read-only" })).toBeVisible(WAIT);
  await picture(page, testInfo, "org-reader-refused");
  await page.reload();
  await expect(page.getByLabel("What it does", { exact: true })).toHaveValue("Bakes bread.", WAIT);
});

test("Org: who runs the server picks the theme there, and the others read it", async ({ float }, testInfo) => {
  const { admin, owner } = float;
  try {
    let page = await goToSettingsPage(admin, "Org");
    const theme = page.getByLabel("Theme", { exact: true });
    await theme.selectOption({ label: "Plain" });
    await expect(page.locator("html")).toHaveAttribute("data-ui-theme", "plain", WAIT);
    await page.reload();
    await expect(theme.locator("option:checked")).toHaveText("Plain", WAIT);
    await picture(page, testInfo, "org-theme-admin");

    page = await goToSettingsPage(owner, "Org");
    const line = page.locator(".fl-field", { hasText: "Theme" });
    await expect(line).toContainText("Plain", WAIT);
    await expect(line.getByRole("combobox")).toHaveCount(0);
    await picture(page, testInfo, "org-theme-owner");
    expect(await owner.status("PATCH", "/api/instance/settings/general", { uiTheme: null })).toBe(403);
  } finally {
    // A setting of the whole server: the next journey must not find it changed.
    await admin.ok("PATCH", "/api/instance/settings/general", { uiTheme: null });
  }
});

test("People: the owner sees who belongs, lets an agent in, changes a role, removes and invites", async ({ float }, testInfo) => {
  const { company, owner, member } = float;
  const invite = await owner.ok<{ token: string }>("POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "agent" });
  await member.ok("POST", `/api/invites/${invite.token}/accept`, { requestType: "agent", agentName: "Helper Hana", adapterType: "claude_local", capabilities: "Answers questions" });

  const page = await goToSettingsPage(owner, "People");
  await expect(page.getByText("Helper Hana")).toBeVisible(WAIT);
  await picture(page, testInfo, "people-with-a-request");
  // The server lets an agent in only where there is a CEO to lead it, and the page says so.
  await page.getByRole("button", { name: "Approve agent" }).click();
  await expect(page.getByText("this company has no active CEO")).toBeVisible(WAIT);
  await picture(page, testInfo, "people-refused");
  await scriptAgent(float, "Head Baker", "", "ceo");
  await page.getByRole("button", { name: "Approve agent" }).click();
  await expect(page.getByRole("button", { name: "Approve agent" })).toHaveCount(0, WAIT);

  const line = (name: string) => page.locator(".fl-item", { hasText: name });
  await expect(line("Mia Member")).toContainText("Operator");
  const mias = page.getByRole("button", { name: "Actions for Mia Member" });
  await mias.click();
  await page.getByRole("menuitem", { name: "Edit" }).click();
  await expect(page.getByRole("dialog").getByLabel("Organization role")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(mias).toBeFocused();
  await mias.click();
  await page.getByRole("menuitem", { name: "Edit" }).click();
  await page.getByRole("dialog").getByLabel("Organization role").selectOption("viewer");
  await page.getByRole("button", { name: "Save member" }).click();
  await expect(line("Mia Member")).toContainText("Viewer", WAIT);
  await expect(mias).toBeFocused();

  await page.getByRole("button", { name: "Actions for Ravi Reader" }).click();
  await page.getByRole("menuitem", { name: "Remove" }).click();
  await page.getByRole("button", { name: "Remove member" }).click();
  await expect(line("Ravi Reader")).toHaveCount(0, WAIT);

  await page.reload();
  await expect(line("Mia Member")).toContainText("Viewer", WAIT);
  await expect(line("Ravi Reader")).toHaveCount(0);
  await expect(page.getByText("Helper Hana")).toHaveCount(0);
  await picture(page, testInfo, "people");

  await page.getByRole("button", { name: "Invite somebody" }).click();
  await page.getByRole("button", { name: "Create invite" }).click();
  await expect(page.getByLabel("Latest invite URL")).toHaveValue(/\/invite\//, WAIT);
  await picture(page, testInfo, "people-invite");
  await page.reload();
  await expect(page.getByRole("row").filter({ hasText: "Active" }).filter({ hasText: "operator" }).first()).toBeVisible(WAIT);
});

test("Keys: the owner adds and removes a key, and a member keeps one of their own", async ({ float }, testInfo) => {
  const { company, owner, member } = float;
  const page = await goToSettingsPage(owner, "Keys");
  await expect(page.getByText("No keys yet")).toBeVisible(WAIT);
  await picture(page, testInfo, "keys-empty");

  const add = async (name: string) => {
    await page.getByRole("button", { name: "Add a key" }).click();
    const sheet = page.getByRole("dialog", { name: "Add a key" });
    await sheet.getByLabel("Name", { exact: true }).fill(name);
    await sheet.getByLabel("Value", { exact: true }).fill("not-a-real-key");
    await sheet.getByRole("button", { name: "Create key" }).click();
    return sheet;
  };
  await expect(await add("Mail service")).toHaveCount(0, WAIT);
  // As today, a new key opens with its details; they are closed to come back to the list.
  await page.getByTestId("secret-details").getByRole("button", { name: "Close" }).click(WAIT);
  const line = page.getByTestId("secrets-card-view").getByText("Mail service", { exact: true });
  await expect(line).toBeVisible(WAIT);
  await expect(page.getByTestId("secrets-card-view")).toContainText("Not used yet");
  // The same name a second time is refused, and nothing typed is lost.
  const refused = await add("Mail service");
  await expect(refused.getByText("already exists")).toBeVisible(WAIT);
  await expect(refused.getByLabel("Name", { exact: true })).toHaveValue("Mail service");
  await picture(page, testInfo, "keys-refused");
  await refused.getByRole("button", { name: "Cancel" }).click();
  await expect(page.getByRole("button", { name: "Add a key" })).toBeFocused();

  await page.reload();
  await expect(line).toBeVisible(WAIT);
  await picture(page, testInfo, "keys");
  await line.click();
  const details = page.getByTestId("secret-details");
  await expect(details.getByText("mail-service", { exact: true })).toBeVisible(WAIT);
  await details.getByRole("button", { name: "More actions for Mail service" }).click();
  await page.getByRole("menuitem", { name: "Delete key" }).click();
  await page.getByRole("dialog", { name: "Delete key" }).getByRole("button", { name: "Delete key" }).click();
  await expect(line).toHaveCount(0, WAIT);
  await page.reload();
  await expect(page.getByText("No keys yet")).toBeVisible(WAIT);

  // A key that each person provides: Keys opens a member on their own.
  await owner.ok("POST", `/api/companies/${company.id}/user-secret-definitions`, { name: "My GitHub token", key: "my-github-token" });
  const mine = await goToSettingsPage(member, "Keys");
  await mine.getByRole("button", { name: "Set value" }).click(WAIT);
  await mine.getByRole("dialog").getByLabel("Your value").fill("not-a-real-token", WAIT);
  await mine.getByRole("button", { name: "Save value" }).click();
  await expect(mine.getByRole("button", { name: "Replace" })).toBeVisible(WAIT);
  await mine.reload();
  await expect(mine.getByRole("button", { name: "Replace" })).toBeVisible(WAIT);
  await picture(mine, testInfo, "keys-mine");
});

test("Keys: an agent asks to use a key, and the owner approves it", async ({ float }, testInfo) => {
  const { company, owner } = float;
  const key = await owner.ok<{ id: string }>("POST", `/api/companies/${company.id}/secrets`, { name: "Camera token", value: "not-a-real-key" });
  const ask = JSON.stringify({ kind: "binding", secretId: key.id, configPath: "env.CAMERA_TOKEN", justification: "I need it to read the photos." });
  // The agent has to say for whom: itself. It knows its own id from the run's environment.
  const agent = await scriptAgent(float, "Camera Helper", `
    const body = { ...${ask}, targetAgentId: process.env.PAPERCLIP_AGENT_ID };
    fetch(process.env.PAPERCLIP_API_URL + "/api/agents/me/secret-proposals", {
      method: "POST",
      headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json" },
      body: JSON.stringify(body),
    }).then(async (answer) => { console.log(answer.status, await answer.text()); process.exit(answer.ok ? 0 : 1); });
  `);
  await owner.ok("POST", `/api/agents/${agent.id}/heartbeat/invoke`, {});
  await expect.poll(async () => (await owner.ok<unknown[]>("GET", `/api/companies/${company.id}/secret-proposals?status=pending`)).length, WAIT).toBe(1);

  const page = await goToSettingsPage(owner, "Keys");
  const tabs = page.getByRole("tab", { name: /^Proposals/ });
  if (onPhone(page)) await page.getByRole("main").getByRole("combobox").first().selectOption("proposals");
  else await tabs.click();
  await expect(page.getByRole("main")).toContainText("Camera Helper wants to use Camera token", WAIT);
  await expect(page.getByRole("main")).toContainText("Agents ask here before they save a new key, and before they use one that needs a person.");
  // One page, one word.
  await expect(page.getByRole("main")).toContainText("Always ask a person first for these keys");
  await expect(page.getByRole("main")).not.toContainText(/\bsecrets?\b/i);
  await picture(page, testInfo, "keys-asked");
  await page.getByRole("button", { name: "Approve access" }).click();
  await expect(page.getByText("You’re caught up. No requests are waiting.")).toBeVisible(WAIT);
  // A reload opens "Keys" again, and there the key now says who uses it.
  await page.reload();
  await expect(page.getByRole("main")).toContainText("Used by Camera Helper", WAIT);
  await picture(page, testInfo, "keys-approved");
});

test("Settings and the Server page stand where every Float page stands", async ({ float }, testInfo) => {
  await idleAgent(float, "Night Baker"); // without an agent the offer of a first one lies over the Dashboard
  const page = await float.admin.open("/inbox");
  const phone = onPhone(page);
  // On the computer also in a smaller window, where the column begins right beside the app's sidebar.
  for (const width of phone ? [page.viewportSize()!.width] : [1440, 1024]) {
    await page.setViewportSize({ width, height: page.viewportSize()!.height });
    await goTo(page, "Dashboard");
    await expect(title(page, "Dashboard")).toBeVisible(WAIT);
    // Where Float's frame puts a page's title: 28 px into a column 860 px wide in the middle of the main area, and 40 px
    // down. On a phone, 16 px from the edge.
    const area = page.locator("#main-content");
    const box = (await area.boundingBox())!;
    const inside = await area.evaluate((main) => main.clientWidth);
    const edge = phone ? 16 : box.x + Math.max(0, (inside - 860) / 2) + 28;
    /** Within 1 px of that place, or `right` px further on. */
    const stands = async (what: Locator, right = 0) => {
      await expect(what).toBeVisible(WAIT);
      await expect.poll(async () => Math.abs((await what.boundingBox())!.x - edge - right)).toBeLessThanOrEqual(1);
      if (!phone) await expect.poll(async () => Math.abs((await what.boundingBox())!.y - box.y - 40)).toBeLessThanOrEqual(1);
    };
    for (const name of ["You", "Org", "People", "Keys"]) {
      await row(await openSettings(page), name).click();
      const list = page.getByRole("navigation", { name: "Settings" });
      if (phone) {
        await stands(title(page, name));
      } else {
        await stands(list);
        await stands(title(page, name), 260); // the list is 232 px wide, and 28 px stand between it and the page
      }
      await picture(page, testInfo, `edge-${width}-${name}`);
    }
    // The list doesn't move on the way to the Server page.
    if (!phone) {
      await row(page.getByRole("navigation", { name: "Settings" }), "Server").click();
      await expect(page).toHaveURL(/\/server$/, WAIT);
      await stands(page.getByRole("navigation", { name: "Settings" }));
      await picture(page, testInfo, `edge-${width}-Server`);
    }
  }
});

test("At 320 px long names are read whole, and what one presses or types in is large enough", async ({ float }, testInfo) => {
  const { company, owner, member } = float;
  const long = "Project notification email address for the whole bakery";
  await member.ok("PATCH", "/api/auth/profile", { name: "Maximiliana Alexandrovna Featherstonehaugh-Wolfeschlegel" });
  await owner.ok("POST", `/api/companies/${company.id}/secrets`, { name: long, value: "not-a-real-key" });
  const open = async (path: string, name: string) => {
    const page = await owner.open(path);
    await page.setViewportSize({ width: 320, height: 700 });
    await expect(title(page, name)).toBeVisible(WAIT);
    return page;
  };
  const fits = async (page: Page) => expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
  const whole = (line: Locator) => expect.poll(() => line.evaluate((e) => e.scrollWidth <= e.clientWidth + 1 && e.scrollHeight <= e.clientHeight + 1), WAIT).toBe(true);
  const size = async (what: Locator) => {
    const box = (await what.boundingBox())!;
    return Math.min(Math.round(box.width), Math.round(box.height));
  };

  let page = await open("/company/settings/members", "People");
  await whole(page.locator(".fl-row-main b", { hasText: "Maximiliana" }));
  await fits(page);
  await picture(page, testInfo, "narrow-people");

  page = await open("/company/settings/instance/profile", "You");
  // Each name stands on one line, with room to type under it or beside it.
  expect((await page.locator('label[for="current-password"]').boundingBox())!.height).toBeLessThanOrEqual(46);
  expect((await page.locator('label[for="current-password"] >> xpath=..').boundingBox())!.height).toBeGreaterThanOrEqual(80);
  expect((await page.getByLabel("Current password").boundingBox())!.width).toBeGreaterThanOrEqual(200);
  // The tick keeps its size, and is pressed well beside it too.
  const tick = page.getByRole("checkbox", { name: "Sign out of my other devices" });
  await tick.scrollIntoViewIfNeeded();
  const at = (await tick.boundingBox())!;
  await page.mouse.click(at.x + at.width / 2, at.y - 10);
  await expect(tick).toBeChecked();
  await fits(page);
  await picture(page, testInfo, "narrow-you");

  page = await open("/company/settings", "Org");
  expect(await size(page.getByRole("button", { name: "The display name for your organization." }))).toBeGreaterThanOrEqual(44);
  await fits(page);

  page = await open("/company/settings/secrets", "Keys");
  await whole(page.locator(".fl-key-main .truncate", { hasText: long }));
  await fits(page);
  await picture(page, testInfo, "narrow-keys");
  // A card's own letter color is taken, where a theme gives it one.
  await page.addStyleTag({ content: "* { --card-foreground: rgb(200, 0, 0) !important; }" });
  await expect(page.locator(".fl-key-main .truncate", { hasText: long })).toBeVisible();
  await expect.poll(() => page.locator("[data-testid=secrets-card-view]").evaluate((e) => getComputedStyle(e).color)).toBe("rgb(200, 0, 0)");
  await page.getByRole("button", { name: "Add a key" }).click();
  const sheet = page.getByRole("dialog", { name: "Add a key" });
  expect(await size(sheet.getByRole("button", { name: "Close" }))).toBeGreaterThanOrEqual(44);
  expect(await size(sheet.getByRole("button", { name: "More options" }))).toBeGreaterThanOrEqual(44);
});

test("Org: stop all work, and start it again", async ({ float }, testInfo) => {
  const { company, admin, owner, reader } = float;
  const agent = await scriptAgent(float, "Slow Sorter", "setTimeout(() => {}, 600_000)");
  await owner.ok("POST", `/api/agents/${agent.id}/heartbeat/invoke`, {});
  const stopStatus = () => owner.ok<{ activeRuns: number; emergencyStopped: boolean; verifiedStopped: boolean }>("GET", `/api/companies/${company.id}/stop-status`);
  await expect.poll(async () => (await stopStatus()).activeRuns, WAIT).toBe(1);

  const stopButton = (page: Page) => page.getByRole("button", { name: "Stop all work now" });
  const stopNow = async (page: Page) => {
    await stopButton(page).click();
    await page.getByRole("dialog", { name: "Stop all work?" }).getByRole("button", { name: "Stop", exact: true }).click();
  };
  // A reader sees the button as before, and the server refuses.
  let page = await goToSettingsPage(reader, "Org");
  await expectOwnerName(page, "Unassigned (no default owner)");
  await stopNow(page);
  await expect(page.getByRole("alert").filter({ hasText: "read-only" })).toBeVisible(WAIT);
  await picture(page, testInfo, "stop-reader-refused");
  expect((await stopStatus()).emergencyStopped).toBe(false);

  page = await goToSettingsPage(owner, "Org");
  await expect(stopButton(page)).toBeVisible(WAIT);
  // The keyboard can be seen on the list of decision owners.
  const owners = page.locator(".fl-set-owner select");
  await owners.focus();
  await page.keyboard.press("Shift+Tab");
  await page.keyboard.press("Tab");
  await expect(owners).toBeFocused();
  expect(await owners.evaluate((list) => getComputedStyle(list).outlineStyle)).not.toBe("none");
  await stopButton(page).click(WAIT);
  const sheet = page.getByRole("dialog", { name: "Stop all work?" });
  await expect(sheet).toContainText("Every agent stops at once, and running work breaks off. Nothing new starts until you press Start all work again.");
  await expect(sheet).toContainText("Now: 1 running, 0 waiting.", WAIT);
  await picture(page, testInfo, "stop-asks");
  await sheet.getByRole("button", { name: "Cancel" }).click();
  await expect(sheet).toHaveCount(0);
  expect((await stopStatus()).activeRuns).toBe(1);

  // A key that is held or pressed twice only asks. It never answers.
  const sent: string[] = [];
  page.on("request", (request) => { if (request.method() === "POST" && request.url().endsWith("/emergency-stop")) sent.push(request.url()); });
  for (const pause of [30, 200]) {
    await stopButton(page).focus();
    for (let press = 0; press < 6; press += 1) {
      await page.keyboard.down("Enter"); // down again without up is what a held key sends
      if (pause > 100) await page.keyboard.up("Enter");
      await page.waitForTimeout(pause);
    }
    await page.keyboard.up("Enter");
    await expect(sheet).toBeVisible();
    await sheet.getByRole("button", { name: "Cancel" }).click();
    await expect(sheet).toHaveCount(0);
  }
  expect(sent).toEqual([]);
  expect((await stopStatus()).activeRuns).toBe(1);

  // Until the server has confirmed the end, the page doesn't say that every agent has stopped. Then it says so by itself.
  const status = (url: URL) => url.pathname === `/api/companies/${company.id}/stop-status`;
  await page.route(status, async (route) => {
    const response = await route.fetch();
    await route.fulfill({ response, json: { ...await response.json(), verifiedStopped: false, unconfirmedLeaseCount: 1 } });
  });
  await stopButton(page).click();
  await sheet.getByLabel("Reason").fill("Trying the stop button");
  // A double click answers once.
  await sheet.getByRole("button", { name: "Stop", exact: true }).dblclick();
  await expect.poll(async () => (await stopStatus()).verifiedStopped, WAIT).toBe(true);
  await page.waitForResponse((response) => status(new URL(response.url())), WAIT);
  await expect(page.getByText("Not everything is confirmed as stopped")).toBeVisible(WAIT);
  await expect(page.getByText("Every agent has stopped")).toHaveCount(0);
  await page.unroute(status);
  await expect(page.getByText("Every agent has stopped")).toBeVisible(WAIT);
  expect(sent).toHaveLength(1);
  // The button that asked is gone: the keyboard is with what the page now says.
  await expect(page.locator("[data-float-back]")).toBeFocused();
  await expect(page.getByText("Programs they had started can still be running.")).toBeVisible();
  expect(await stopStatus()).toMatchObject({ emergencyStopped: true, verifiedStopped: true, activeRuns: 0 });
  await page.reload();
  await expect(page.getByText("Every agent has stopped")).toBeVisible(WAIT);
  await expect(page.getByText("Programs they had started can still be running.")).toBeVisible();
  await expect(page.getByText("Reason: Trying the stop button").first()).toBeVisible();
  await expect(stopButton(page)).toHaveCount(0);
  await picture(page, testInfo, "stopped");
  // Today's proofs stay, behind "Details".
  await page.getByText("Details", { exact: true }).click();
  await expect(page.getByText("Live stop-verification proof")).toBeVisible();
  await expect(page.getByRole("button", { name: "Refresh proof" })).toBeVisible();

  await page.getByRole("button", { name: "Start all work again" }).click();
  await expect(stopButton(page)).toBeVisible(WAIT);
  await expect(page.locator("[data-float-back]")).toBeFocused();
  await page.reload();
  await expect(stopButton(page)).toBeVisible(WAIT);
  expect((await stopStatus()).emergencyStopped).toBe(false);

  // A paused company offers no stop; its state is behind "Details".
  await admin.ok("PATCH", `/api/companies/${company.id}`, { status: "paused" });
  await page.reload();
  await page.getByText("Details", { exact: true }).click(WAIT);
  await expect(page.getByText("Paused (manual)")).toBeVisible(WAIT);
  await expect(stopButton(page)).toHaveCount(0);
});
