import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect } from "@playwright/test";
import { setup } from "./agent-chat.shared";

test.setTimeout(150_000);

/** An active company member with one main agent, made in the throwaway instance's own database. */
async function addPersonWithPrimaryAgent(companyId: string, agentId: string) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    const userId = `colleague-${companyId.slice(0, 8)}`;
    await sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
      values (${userId}, 'Person Colleague', ${`${userId}@example.test`}, true, now(), now())`;
    await sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role)
      values (${companyId}, 'user', ${userId}, 'active', 'operator')`;
    await sql`insert into user_company_preferences (company_id, user_id, primary_agent_id, primary_agent_initialized)
      values (${companyId}, ${userId}, ${agentId}, true)`;
    return userId;
  } finally { await sql.end(); }
}

// An open sidebar drops a removed person's main agent and shows it again when their company access is restored,
// with no page reload: an instance admin changes the person's access through the same route the Instance Access
// screen uses, and the company member activity refreshes the sidebar's list live.
test("an open sidebar drops a removed person's main agent and shows it again when access is restored, without a reload", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    const target = f.agents[1];
    const person = await addPersonWithPrimaryAgent(f.company.id, target.id);
    await page.addInitScript(() => {
      const browser = window as typeof window & { companyLiveSockets: WebSocket[] };
      browser.companyLiveSockets = [];
      browser.WebSocket = class extends WebSocket {
        constructor(url: string | URL, protocols?: string | string[]) {
          super(url, protocols);
          if (new URL(url, location.href).pathname.endsWith("/events/ws")) browser.companyLiveSockets.push(this);
        }
      };
    });
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    const row = nav.getByRole("button", { name: new RegExp(`${target.name}, Person Colleague`) });
    await expect(row).toBeVisible({ timeout: 45_000 });
    // Wait for the sidebar's live connection before changing access, so the change is delivered to the open page.
    await page.waitForFunction(() => (window as typeof window & { companyLiveSockets: WebSocket[] })
      .companyLiveSockets.some(socket => socket.readyState === WebSocket.OPEN));
    // Mark this document so the assertions also prove the page was never reloaded.
    const marker = await page.evaluate(() => {
      const value = `sidebar-proof-${Math.random().toString(36).slice(2)}`;
      (window as unknown as { __sidebarProof?: string }).__sidebarProof = value;
      return value;
    });

    const removed = await request.put(`/api/admin/users/${person}/company-access`, {
      data: { companyIds: [] },
    });
    expect(removed.ok(), `${removed.status()} ${await removed.text()}`).toBe(true);
    await expect(row).toHaveCount(0, { timeout: 30_000 });

    const restored = await request.put(`/api/admin/users/${person}/company-access`, {
      data: { companyIds: [f.company.id] },
    });
    expect(restored.ok(), `${restored.status()} ${await restored.text()}`).toBe(true);
    await expect(row).toBeVisible({ timeout: 30_000 });
    expect(await page.evaluate(() => (window as unknown as { __sidebarProof?: string }).__sidebarProof)).toBe(marker);
  } finally { await f.restore(); }
});
