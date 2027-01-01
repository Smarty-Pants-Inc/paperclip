import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect, type APIRequestContext, type Page, type TestInfo } from "@playwright/test";
import { setup } from "./agent-chat.shared";

test.setTimeout(150_000);
test.use({ actionTimeout: 20_000 });

// What is marked when a person connects an app and changes nothing, for one app of each kind: one that only a person can
// sign in to, one that holds a person's own mail, and one an organization shares. The server and database are real; the
// outside service's own sign-in page is never reached.

async function choosePrimary(request: APIRequestContext, companyId: string, agentId: string) {
  const response = await request.put(`/api/companies/${companyId}/primary-agent/me`, { data: { primaryAgentId: agentId } });
  expect(response.ok(), await response.text()).toBe(true);
}

/** The first agent becomes the person's own by itself; take that away in the throwaway instance's own database. */
async function clearPrimary(request: APIRequestContext, companyId: string) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    await sql`update user_company_preferences set primary_agent_id = null where company_id = ${companyId}`;
  } finally { await sql.end(); }
  expect((await (await request.get(`/api/companies/${companyId}/primary-agent/me`)).json()).primaryAgentId).toBeNull();
}

async function clickCard(page: Page, prefix: string) {
  await page.goto(`/${prefix}/apps`);
  await page.getByRole("searchbox", { name: "Search plugins" }).fill("Granola");
  await page.getByRole("button", { name: "Connect Granola", exact: true }).click();
}

async function openSetup(page: Page, prefix: string, source: string) {
  await page.goto(`/${prefix}/apps/connect?source=${source}`);
  await expect(page.getByRole("button", { name: "Change", exact: true }).or(page.getByRole("radio", { name: "Any agent", exact: true })).first())
    .toBeVisible({ timeout: 45_000 });
}

/** The two questions sit behind "Change", unless something in them still needs an answer. */
async function openChoices(page: Page) {
  const change = page.getByRole("button", { name: "Change", exact: true });
  if (!await page.getByRole("radio", { name: "Any agent", exact: true }).isVisible()) await change.click();
  await expect(page.getByRole("radio", { name: "Any agent", exact: true })).toBeVisible();
}

const picture = (page: Page, info: TestInfo, name: string) => page.screenshot({ path: info.outputPath(`${name}.png`), fullPage: true });

test("an app only a person can sign in to starts with that person's own agent", async ({ page, request }, info) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await choosePrimary(request, f.company.id, f.agents[0].id);
    await openSetup(page, f.company.issuePrefix, "granola");
    await expect(page.getByText("Connects as you, available to 1 selected agent.")).toBeVisible({ timeout: 20_000 });
    await expect(page.getByRole("button", { name: "Continue to Granola" })).toBeEnabled();
    await openChoices(page);
    await expect(page.getByText("Agents can use it only while they work for you.")).toBeVisible();
    await expect(page.getByRole("radio", { name: "Just agents I pick", exact: true })).toBeChecked();
    await expect(page.getByText("Only the agents you choose below.")).toBeVisible();
    await expect(page.getByText("Every agent here, and every agent added later.")).toBeVisible();
    await picture(page, info, "granola-own-agent");
    // The wide choice stays one press away.
    await page.getByRole("radio", { name: "Any agent", exact: true }).click();
    await expect(page.getByText("Connects as you, available to all agents.")).toBeVisible();
    await expect(page.getByRole("button", { name: "Continue to Granola" })).toBeEnabled();
  } finally { await f.restore(); }
});

test("without an own agent the list is empty, and neither Continue nor one click goes on before a choice", async ({ page, request }, info) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await clearPrimary(request, f.company.id);
    // From the card, where the app normally connects in one click.
    await clickCard(page, f.company.issuePrefix);
    const proceed = page.getByRole("button", { name: "Continue to Granola" });
    await expect(proceed).toBeVisible({ timeout: 45_000 });
    await expect(proceed).toBeDisabled();
    await expect(page.getByText("Pick at least one agent to continue.")).toBeVisible();
    await expect(page.getByRole("radio", { name: "Just agents I pick", exact: true })).toBeChecked();
    await picture(page, info, "granola-no-own-agent");
    const connections = await (await request.get(`/api/companies/${f.company.id}/tools/connections`)).json();
    expect(connections.connections).toEqual([]);
    await page.getByRole("radio", { name: "Any agent", exact: true }).click();
    await expect(proceed).toBeEnabled();
  } finally { await f.restore(); }
});

test("on a phone, a person without an own agent picks two and goes on", async ({ page, request }, info) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.setViewportSize({ width: 390, height: 844 });
    await clearPrimary(request, f.company.id);
    await openSetup(page, f.company.issuePrefix, "granola");
    const proceed = page.getByRole("button", { name: "Continue to Granola" });
    await expect(proceed).toBeDisabled();
    await page.getByRole("button", { name: "Select agents" }).click();
    const picker = page.getByRole("dialog");
    // The first pick must not close the list, or nobody could pick a second agent.
    await picker.getByText(f.agents[0].name, { exact: true }).click();
    await picker.getByText(f.agents[1].name, { exact: true }).click();
    await picker.getByRole("button", { name: "Done" }).click();
    await expect(page.getByText("Connects as you, available to 2 selected agents.")).toBeVisible();
    await expect(proceed).toBeEnabled();
    await picture(page, info, "granola-phone");
  } finally { await f.restore(); }
});

test("with an own agent, one click on the card still starts sign-in, for that agent only", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await choosePrimary(request, f.company.id, f.agents[0].id);
    const connect = page.waitForRequest((r) => r.method() === "POST" && r.url().endsWith("/tools/apps/connect"), { timeout: 45_000 });
    await clickCard(page, f.company.issuePrefix);
    expect((await connect).postDataJSON()).toMatchObject({ galleryKey: "granola", grantKind: "user" });
    await expect(page.getByRole("button", { name: "Continue to Granola" })).toHaveCount(0);
  } finally { await f.restore(); }
});

/** An agent at work on a task asks for Granola, the way a real run does. */
const ASKS_FOR_GRANOLA = `
const response = await fetch(process.env.PAPERCLIP_RUNTIME_TOOLS_CONNECTION_REQUEST_URL, {
  method: "POST",
  headers: { authorization: "Bearer " + process.env.PAPERCLIP_RUNTIME_TOOLS_TOKEN, "content-type": "application/json" },
  body: JSON.stringify({ service: "granola" }),
});
if (!response.ok) throw new Error(response.status + ": " + await response.text());
`;

test("an app another agent asks for starts with that agent alone, not with the person's own", async ({ page, request }, info) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await choosePrimary(request, f.company.id, f.agents[0].id);
    const asking = f.agents[1];
    const changed = await request.patch(`/api/agents/${asking.id}`, { data: {
      adapterType: "process", adapterConfig: { command: process.execPath, args: ["--input-type=module", "-e", ASKS_FOR_GRANOLA] }, replaceAdapterConfig: true,
    } });
    expect(changed.ok(), await changed.text()).toBe(true);
    const created = await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Read the meeting notes", status: "in_progress", assigneeAgentId: asking.id } });
    const issue = await created.json();
    await page.goto(`/${f.company.issuePrefix}/issues/${issue.identifier}`);
    await page.getByRole("button", { name: /^Connect/ }).first().click({ timeout: 60_000 });
    const dialog = page.getByRole("dialog");
    const proceed = dialog.getByRole("button", { name: "Continue to Granola" });
    await expect(proceed).toBeEnabled({ timeout: 30_000 });
    await expect(dialog.getByText("Connects as you, available to 1 selected agent.")).toBeVisible();
    await dialog.getByRole("button", { name: "Change", exact: true }).click();
    await expect(dialog.getByRole("button", { name: "1 agent selected" }).or(dialog.getByRole("button", { name: asking.name }))).toBeVisible();
    await dialog.getByRole("button", { name: "1 agent selected" }).or(dialog.getByRole("button", { name: asking.name })).click();
    const picker = page.getByRole("dialog").last();
    await expect(picker.getByRole("checkbox", { checked: true })).toHaveCount(1);
    await expect(picker.locator("label").filter({ hasText: asking.name }).getByRole("checkbox")).toBeChecked();
    await picture(page, info, "granola-asked-for");
    await picker.getByRole("button", { name: "Done" }).click();
    // The sign-in starts. Before, the page refused it here: the asking agent was not in the list.
    const connect = page.waitForRequest((r) => r.method() === "POST" && r.url().endsWith("/tools/apps/connect"), { timeout: 30_000 });
    await proceed.click();
    expect((await connect).postDataJSON()).toMatchObject({ galleryKey: "granola", grantKind: "user" });
    await expect(page.getByText("Include the requesting agent")).toHaveCount(0);
  } finally { await f.restore(); }
});

test("an app with a person's own meetings starts with \"Just me\" and that person's own agent", async ({ page, request }, info) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await choosePrimary(request, f.company.id, f.agents[0].id);
    await openSetup(page, f.company.issuePrefix, "fireflies");
    await expect(page.getByText("Connects as you, available to 1 selected agent.")).toBeVisible({ timeout: 20_000 });
    await openChoices(page);
    await expect(page.getByRole("radio", { name: "Just me", exact: true })).toBeChecked();
    await expect(page.getByRole("radio", { name: "Just agents I pick", exact: true })).toBeChecked();
    await picture(page, info, "fireflies-own-agent");
    await page.getByRole("radio", { name: "Any human in the organization", exact: true }).click();
    await expect(page.getByText("Agents can use it while they work for anyone here.")).toBeVisible();
    await expect(page.getByText("Connects for everyone in your organization, available to 1 selected agent.")).toBeVisible();
  } finally { await f.restore(); }
});

test("Gmail starts with \"Just me\" and that person's own agent", async ({ page, request }, info) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await choosePrimary(request, f.company.id, f.agents[0].id);
    await openSetup(page, f.company.issuePrefix, "gmail");
    await expect(page.getByText("Connects as you, available to 1 selected agent.")).toBeVisible({ timeout: 20_000 });
    await openChoices(page);
    await expect(page.getByRole("radio", { name: "Just me", exact: true })).toBeChecked();
    await expect(page.getByRole("radio", { name: "Just agents I pick", exact: true })).toBeChecked();
    await picture(page, info, "gmail-own-agent");
  } finally { await f.restore(); }
});

test("an app an organization shares keeps what was marked before", async ({ page, request }, info) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await choosePrimary(request, f.company.id, f.agents[0].id);
    await openSetup(page, f.company.issuePrefix, "notion");
    await expect(page.getByText("Connects for everyone in your organization, available to all agents.")).toBeVisible({ timeout: 20_000 });
    await openChoices(page);
    await expect(page.getByRole("radio", { name: "Any human in the organization", exact: true })).toBeChecked();
    await expect(page.getByRole("radio", { name: "Any agent", exact: true })).toBeChecked();
    await picture(page, info, "notion-shared");
  } finally { await f.restore(); }
});
