import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect } from "@playwright/test";
import { setup } from "./agent-chat.shared";

test.setTimeout(150_000);

/** An active member of the company with no main agent yet, made in the throwaway instance's own database. */
async function addColleague(companyId: string) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    const userId = `colleague-${companyId.slice(0, 8)}`;
    await sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
      values (${userId}, 'Person Colleague', ${`${userId}@example.test`}, true, now(), now())`;
    await sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role)
      values (${companyId}, 'user', ${userId}, 'active', 'owner')`;
    return userId;
  } finally { await sql.end(); }
}

// The local board is an instance admin: it sees the control on an agent's page, picks a person and makes the agent
// their main agent; the agent then shows in the sidebar under that person's name.
test("an instance admin makes an agent a named person's main agent from the agent's page", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await addColleague(f.company.id);
    const target = f.agents[1];
    await page.goto(`/${f.company.issuePrefix}/agents/${target.id}`);
    const open = page.getByRole("button", { name: "Make this someone's main agent" });
    await expect(open).toBeVisible({ timeout: 45_000 });
    await open.click();
    const dialog = page.getByRole("dialog");
    await dialog.getByLabel("Person").selectOption({ label: "Person Colleague" });
    await dialog.getByRole("button", { name: "Make main agent" }).click();
    await expect(dialog).toBeHidden({ timeout: 20_000 });
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    // The read-only row names the agent and its person.
    await expect(nav.getByRole("button", { name: new RegExp(`${target.name}, Person Colleague`) })).toBeVisible({ timeout: 30_000 });
  } finally { await f.restore(); }
});

test("the server's refusal is shown in the dialog: an agent that is already another person's main agent", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    const first = await addColleague(f.company.id);
    const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
    const sql = postgres(config.database.connectionString, { max: 1 });
    try {
      const second = `second-${f.company.id.slice(0, 8)}`;
      await sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
        values (${second}, 'Person Second', ${`${second}@example.test`}, true, now(), now())`;
      await sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role)
        values (${f.company.id}, 'user', ${second}, 'active', 'owner')`;
      await sql`insert into user_company_preferences (company_id, user_id, primary_agent_id, primary_agent_initialized)
        values (${f.company.id}, ${first}, ${f.agents[1].id}, true)`;
    } finally { await sql.end(); }
    await page.goto(`/${f.company.issuePrefix}/agents/${f.agents[1].id}`);
    await page.getByRole("button", { name: "Make this someone's main agent" }).click({ timeout: 45_000 });
    const dialog = page.getByRole("dialog");
    await dialog.getByLabel("Person").selectOption({ label: "Person Second" });
    await dialog.getByRole("button", { name: "Make main agent" }).click();
    await expect(dialog.getByRole("alert")).toContainText("already another person's primary agent", { timeout: 20_000 });
  } finally { await f.restore(); }
});
