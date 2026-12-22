import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

type Fixture = Awaited<ReturnType<typeof setup>>;

/** A routine posts a first digest into the agent's chat, as the upstream digest spec does. */
async function digestFrom(request: APIRequestContext, f: Fixture, agentId: string) {
  const routine = await json(await request.post(`/api/companies/${f.company.id}/routines`, { data: {
    title: "Morning PR review", description: "proactive-digest-fixture", assigneeAgentId: agentId,
  } }));
  await json(await request.post(`/api/routines/${routine.id}/run`, { data: { idempotencyKey: `unread-mark-${agentId}` } }));
}

/**
 * Make `agentId` another person's main agent, in the throwaway instance's own database: the person is an active
 * member of the company with a main-agent preference, as an invited colleague would be.
 */
async function makeOtherPersonsMainAgent(companyId: string, agentId: string) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    const userId = `colleague-${agentId.slice(0, 8)}`;
    await sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
      values (${userId}, 'Bea Colleague', ${`${userId}@example.test`}, true, now(), now())`;
    await sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role)
      values (${companyId}, 'user', ${userId}, 'active', 'member')`;
    await sql`insert into user_company_preferences (company_id, user_id, primary_agent_id, primary_agent_initialized)
      values (${companyId}, ${userId}, ${agentId}, true)`;
  } finally { await sql.end(); }
}

const unreadMarks = (page: Page) => page.getByLabel(/unread chats/);

// With no Chat entry in the sidebar, an unread chat is marked on its agent's row. The mark is exactly one element.
test("an unread digest from the person's own main agent marks its row in the agents section", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const workspace = page.getByRole("navigation", { name: "Workspace navigation" });
    await expect(workspace).toBeVisible();
    await expect(workspace.getByRole("link", { name: "Chat", exact: true })).toHaveCount(0);
    await digestFrom(request, f, f.agent.id);
    await expect(unreadMarks(page)).toHaveCount(1, { timeout: 45_000 });
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    await expect(nav.getByRole("link", { name: new RegExp(`^${f.agent.name}`) }).getByLabel(/unread chats/)).toHaveCount(1);
    await nav.getByRole("link", { name: new RegExp(`^${f.agent.name}`) }).click();
    await expect(unreadMarks(page)).toHaveCount(0, { timeout: 20_000 });
  } finally { await f.restore(); }
});

test("a first digest from a never-visited agent that is nobody's main agent is marked once, in recents", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  const other = f.agents[1];
  try {
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(page.getByRole("navigation", { name: "Workspace navigation" })).toBeVisible();
    await digestFrom(request, f, other.id);
    await expect(unreadMarks(page)).toHaveCount(1, { timeout: 45_000 });
    const recents = page.getByRole("region", { name: "Recents" });
    await expect(recents.getByRole("link", { name: new RegExp(`^${other.name}`) }).getByLabel(/unread chats/)).toHaveCount(1);
    await recents.getByRole("link", { name: new RegExp(`^${other.name}`) }).click();
    await expect(unreadMarks(page)).toHaveCount(0, { timeout: 20_000 });
  } finally { await f.restore(); }
});

test("an unread chat of a pinned agent is marked once, on its pin", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  const other = f.agents[1];
  try {
    const userId = "local-board"; // the local-trusted board user
    await page.addInitScript(([key, value]) => localStorage.setItem(key, value), [
      `paperclip.coordinator.pinned-nav.v1:${encodeURIComponent(userId)}`, JSON.stringify([`agent-chat:${f.company.id}:${other.id}`]),
    ]);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(page.getByRole("navigation", { name: "Workspace navigation" })).toBeVisible();
    await digestFrom(request, f, other.id);
    await expect(unreadMarks(page)).toHaveCount(1, { timeout: 45_000 });
    await expect(page.locator(".design-sidebar-pinned-row").getByRole("button", { name: `Unpin ${other.name}` })).toBeVisible();
    await expect(page.locator(".design-sidebar-pinned-row").getByLabel(/unread chats/)).toHaveCount(1);
  } finally { await f.restore(); }
});

test("on a phone the unread count rides on the button that opens the sidebar and clears when the chat is opened", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const open = page.getByRole("button", { name: /^Open sidebar/ });
    await expect(open).toBeVisible({ timeout: 30_000 });
    const tabs = page.getByRole("navigation", { name: "Mobile navigation" });
    await expect(tabs.getByRole("link", { name: "Tasks" })).toBeVisible();
    await expect(tabs.getByRole("link", { name: /^Chat/ })).toHaveCount(0);
    await digestFrom(request, f, f.agents[1].id);
    await expect(page.getByRole("button", { name: "Open sidebar, 1 unread chats" })).toBeVisible({ timeout: 45_000 });
    await page.getByRole("button", { name: "Open sidebar, 1 unread chats" }).click();
    await page.getByRole("region", { name: "Recents" }).getByRole("link", { name: new RegExp(`^${f.agents[1].name}`) }).click();
    await expect(page.getByRole("button", { name: "Open sidebar", exact: true })).toBeVisible({ timeout: 20_000 });
  } finally { await f.restore(); }
});

// A digest is delivered to the person responsible for the agent, also when that agent is another person's main agent:
// the chat has no row of its own for the viewer then (the row under the colleague opens the colleague's chat), so the
// unread count is shown once as a link to the viewer's chat list.
test("an unread digest from another person's main agent is shown once, as a link to the chat list", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  const theirs = f.agents[1];
  try {
    await makeOtherPersonsMainAgent(f.company.id, theirs.id);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    await expect(nav.getByText(theirs.name)).toBeVisible({ timeout: 30_000 });
    await digestFrom(request, f, theirs.id);
    const link = nav.getByRole("link", { name: "1 unread chats" });
    await expect(link).toHaveCount(1, { timeout: 45_000 });
    await expect(link).toHaveAttribute("href", new RegExp(`/${f.company.issuePrefix}/chats$`));
    await expect(unreadMarks(page)).toHaveCount(0); // no row is marked: none of them opens the viewer's chat
    await link.click();
    await page.getByRole("link", { name: new RegExp(theirs.name) }).first().click();
    await expect(page).toHaveURL(/\/chats\/.+/);
    await expect(nav.getByRole("link", { name: /unread chats/ })).toHaveCount(0, { timeout: 20_000 });
  } finally { await f.restore(); }
});

test("on a phone a task opened from Mine still shows the unread count on the button that opens the sidebar", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "A personal task", status: "todo" } }));
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto(`/${f.company.issuePrefix}/issues?view=mine`);
    await expect(page.getByRole("button", { name: /^Open sidebar/ })).toBeVisible({ timeout: 30_000 });
    await digestFrom(request, f, f.agents[1].id);
    await expect(page.getByRole("button", { name: "Open sidebar, 1 unread chats" })).toHaveCount(1, { timeout: 45_000 });
    await page.locator(`[data-issue-id="${task.id}"]`).getByRole("link").first().click();
    await expect(page.getByRole("button", { name: "Back to inbox" })).toBeVisible({ timeout: 20_000 });
    await expect(page.getByRole("button", { name: "Open sidebar, 1 unread chats" })).toHaveCount(1);
  } finally { await f.restore(); }
});

// Every agent shown in the agents section stays out of the pins, so a pin of another person's main agent is not drawn:
// the unread chat with it is counted in the link, and no row is marked.
test("an unread chat with another person's main agent that the viewer pinned is shown once, as the link", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  const theirs = f.agents[1];
  try {
    await makeOtherPersonsMainAgent(f.company.id, theirs.id);
    await page.addInitScript(([key, value]) => localStorage.setItem(key, value), [
      `paperclip.coordinator.pinned-nav.v1:${encodeURIComponent("local-board")}`, JSON.stringify([`agent-chat:${f.company.id}:${theirs.id}`]),
    ]);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    await expect(nav.getByText(theirs.name).first()).toBeVisible({ timeout: 30_000 });
    await digestFrom(request, f, theirs.id);
    await expect(nav.getByRole("link", { name: "1 unread chats" })).toHaveCount(1, { timeout: 45_000 });
    expect(theirs.urlKey).toBeTruthy();
    const chatPath = `/${f.company.issuePrefix}/chats/${encodeURIComponent(theirs.urlKey)}`;
    await expect(nav.locator(`.design-sidebar-pinned-row a[href="${chatPath}"]`)).toHaveCount(0);
    await expect(unreadMarks(page)).toHaveCount(0);
  } finally { await f.restore(); }
});
